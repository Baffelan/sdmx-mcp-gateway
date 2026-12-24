"""
SDMX MCP Gateway Server

A Model Context Protocol server for progressive SDMX data discovery.
Provides tools, resources, and prompts for exploring statistical data.

Supports both STDIO (development) and Streamable HTTP (production) transports.

Usage:
    # Development (STDIO)
    python main_server.py

    # Production (Streamable HTTP)
    python main_server.py --transport http

    # With MCP Inspector
    mcp dev ./main_server.py
"""

from __future__ import annotations

import argparse
import asyncio
import inspect
import logging
import os
import sys
import tomllib
from pathlib import Path
from typing import Annotated, Any

from mcp.server.mcpserver import Context, MCPServer
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import ToolAnnotations
from pydantic import BaseModel, Field

# Import lifespan and context
from app_context import AppContext, GatewayState, app_lifespan
from code_mode import bind_tool, code_mode_enabled, code_mode_only, render_api
from config import SDMX_ENDPOINTS

# Import structured output models
from models.schemas import (
    CodeChange,
    CodeInfo,
    CodeModeResult,
    CodeOverlap,
    ComparisonSummary,
    ComponentInfo,
    ConceptRef,
    DataAvailabilityResult,
    DataflowDimensionComparisonResult,
    DataflowInfo,
    DataflowListResult,
    DataflowStructureResult,
    DataflowSummary,
    DataUrlResult,
    DescribeDataResult,
    DimensionCodesResult,
    DimensionComparison,
    DimensionInfo,
    DimensionSummary,
    EndpointInfo,
    EndpointListResult,
    FilterInfo,
    FindDataResult,
    KeyBuildResult,
    MetadataAttribute,
    MetadataAttributeValuesResult,
    MetadataCoverage,
    MetadataValue,
    ObservationsResult,
    PaginationInfo,
    ProbeResult,
    QuerySuggestion,
    ReferenceChange,
    ReferenceMetadataResult,
    RepresentationInfo,
    SampleObservation,
    StructureComparisonResult,
    StructureDiagramResult,
    StructureEdge,
    StructureInfo,
    StructureNode,
    SuggestionProbeResult,
    SuggestionResult,
    TimeOverlap,
    TimeRange,
    ValidationResult,
)

# Import resources and prompts
from prompts.sdmx_prompts import (
    sdmx_best_practices,
    sdmx_discovery_guide,
    sdmx_query_builder,
    sdmx_troubleshooting_guide,
)
from resources.sdmx_resources import (
    get_agency_info,
    get_sdmx_format_guide,
    get_sdmx_query_syntax_guide,
    list_known_agencies,
)
from sdmx_progressive_client import SDMXProgressiveClient
from tool_call_middleware import ToolCallMiddleware, configure_usage_log
from tool_list_middleware import (
    CORE_ONLY,
    CORE_TOOLS,
    ToolListMiddleware,
    listed_names,
    tool_profile,
)

# Logger - configured lazily in main() to avoid early writes
logger = logging.getLogger(__name__)

# Configure DNS rebinding protection — auto-detect Railway hostnames + manual override
_extra_hosts: list[str] = []
for env_key in ("MCP_ALLOWED_HOSTS", "RAILWAY_PUBLIC_DOMAIN", "RAILWAY_PRIVATE_DOMAIN"):
    val = os.environ.get(env_key, "")
    for h in val.split(","):
        h = h.strip()
        if h and h not in _extra_hosts:
            _extra_hosts.append(h)
# Include both bare hostname and hostname:* (wildcard port) for each allowed host
_allowed_hosts = ["localhost:*", "127.0.0.1:*", "[::1]:*"]
for h in _extra_hosts:
    _allowed_hosts.append(h)        # bare: sdmx-gateway.up.railway.app
    _allowed_hosts.append(h + ":*") # with port: sdmx-gateway.up.railway.app:8000
_allowed_origins = ["http://localhost:*", "https://localhost:*"]
for h in _extra_hosts:
    _allowed_origins.append("https://" + h)
    _allowed_origins.append("https://" + h + ":*")

_TRANSPORT_SECURITY = TransportSecuritySettings(
    enable_dns_rebinding_protection=True,
    allowed_hosts=_allowed_hosts,
    allowed_origins=_allowed_origins,
)

# serverInfo.version, from pyproject.toml (shipped in the image; the project is
# not installed as a package, so importlib.metadata cannot see it).
_VERSION = tomllib.loads(Path(__file__).with_name("pyproject.toml").read_text())["project"][
    "version"
]

_DEFAULT_PROVIDER = os.environ.get("SDMX_ENDPOINT", "SPC")

# Naming the default provider and the other keys here saves the
# get_current_endpoint and list_available_endpoints calls models open with.
_INSTRUCTIONS = (
    "Finds official statistics from SDMx providers. Default provider: " + _DEFAULT_PROVIDER + " ("
    + SDMX_ENDPOINTS.get(_DEFAULT_PROVIDER, {}).get("name", _DEFAULT_PROVIDER)
    + "). Start there, and use another only when the user names it or the default lacks the data: "
    "pass endpoint='<KEY>' on each call (" + ", ".join(SDMX_ENDPOINTS) + "). "
    "Workflow: list_dataflows -> get_dataflow_structure(include_availability=True) for dimensions "
    "and the codes with data -> get_observations for figures to report, or probe_data_url for a "
    "checked data URL (charts, downloads). If a query is empty: suggest_nonempty_queries. "
    "Whenever you report a figure, give its period and unit and include the `citation` that came "
    "with it, link included."
)

# For clients that asked for the short tool list.
_CORE_INSTRUCTIONS = (
    "Official statistics from SDMx providers. Default provider: " + _DEFAULT_PROVIDER + " ("
    + SDMX_ENDPOINTS.get(_DEFAULT_PROVIDER, {}).get("name", _DEFAULT_PROVIDER)
    + "). Start there, and use another only when the user names it or the default lacks the data: "
    "endpoint='<KEY>' (" + ", ".join(SDMX_ENDPOINTS) + "). "
    "find_data, then get_observations is usually enough. Whenever you report a figure, give its "
    "period and unit and include the `citation` that came with it, link included."
)

mcp = MCPServer(
    "sdmx-gateway",
    title="SDMX Data Gateway",
    version=_VERSION,
    instructions=_INSTRUCTIONS,
    lifespan=app_lifespan,
    middleware=[ToolCallMiddleware(), ToolListMiddleware(_CORE_INSTRUCTIONS)],
)

# Every tool is a read-only query against external statistics providers.
_READ_ONLY_QUERY = ToolAnnotations(readOnlyHint=True, idempotentHint=True, openWorldHint=True)


# =============================================================================
# Helper Functions for Client Resolution
# =============================================================================


def _ad_hoc_default_client() -> SDMXProgressiveClient:
    """Build a one-off SDMXProgressiveClient from startup config.

    Used only by get_session_client when there is no AppContext (direct-call
    tests, unlifespaned servers). Explicit kwargs are passed so this does not
    trigger the audit-H3 no-kwargs warning and is not coupled to any mutable
    module state. The client is not cached anywhere; each fallback call
    produces a fresh instance.
    """
    from config import SDMX_AGENCY_ID, SDMX_BASE_URL

    return SDMXProgressiveClient(
        base_url=SDMX_BASE_URL,
        agency_id=SDMX_AGENCY_ID,
    )


async def get_session_client(ctx: Context[Any, Any] | None) -> SDMXProgressiveClient:
    """
    Get the default-endpoint SDMX client from the lifespan context.

    With an AppContext this is the process-wide pooled client. Callers without an AppContext (direct-call tests) get a
    fresh ad-hoc client bound to the startup-time SDMX_BASE_URL /
    SDMX_AGENCY_ID.

    Args:
        ctx: MCP Context object

    Returns:
        SDMXProgressiveClient for the caller's context
    """
    if ctx is None:
        return _ad_hoc_default_client()

    try:
        lifespan_ctx = ctx.request_context.lifespan_context
        if isinstance(lifespan_ctx, AppContext):
            return await lifespan_ctx.get_client()
    except (AttributeError, TypeError):
        pass
    return _ad_hoc_default_client()


def get_app_context(ctx: Context[Any, Any] | None) -> AppContext | None:
    """
    Get the AppContext from the lifespan context.

    Args:
        ctx: MCP Context object

    Returns:
        AppContext or None if not available
    """
    if ctx is None:
        return None

    try:
        lifespan_ctx = ctx.request_context.lifespan_context
        if isinstance(lifespan_ctx, AppContext):
            return lifespan_ctx
        return None
    except (AttributeError, TypeError):
        return None


async def _resolve_client(
    ctx: Context[Any, Any] | None,
    endpoint: str | None,
) -> tuple[SDMXProgressiveClient, str]:
    """
    Resolve the SDMX client + endpoint key for a tool call.

    Precedence:
      1. Explicit `endpoint` argument (validated against SDMX_ENDPOINTS).
      2. Process default endpoint (SDMX_ENDPOINT at startup).
      3. Falls back to an ad-hoc default client when no AppContext exists
         (direct-call tests only).

    Raises ValueError for unknown endpoints or when no default is set.
    """
    from config import SDMX_ENDPOINTS

    app_ctx = get_app_context(ctx)
    if app_ctx is None:
        if endpoint is not None:
            # Explicit endpoint with no AppContext = misconfig.
            # Surface it instead of silently routing to a startup default.
            raise ValueError(
                "endpoint='" + endpoint + "' was requested but no AppContext "
                "is available. Explicit endpoints require the server lifespan "
                "to have initialised the GatewayState. If you are calling "
                "a tool handler directly in a test, construct an AppContext "
                "(see tests/integration/test_cross_endpoint_tools.py)."
            )
        # Route through get_session_client so tests patching that symbol keep
        # working. Derive the reported ep_key from startup env.
        client = await get_session_client(ctx)
        import os
        if os.getenv("SDMX_BASE_URL"):
            return client, "CUSTOM"
        fallback_ep = os.getenv("SDMX_ENDPOINT", "SPC")
        if fallback_ep not in SDMX_ENDPOINTS:
            fallback_ep = "SPC"
        return client, fallback_ep

    state = app_ctx.state
    key = endpoint or state.default_endpoint_key
    if not key:
        raise ValueError(
            "No endpoint specified and no server default is set. "
            "Pass endpoint=<key> to the tool, or configure SDMX_ENDPOINT "
            "at server startup."
        )
    if key not in SDMX_ENDPOINTS:
        raise ValueError(
            "Unknown endpoint '" + key + "'. Valid: "
            + ", ".join(SDMX_ENDPOINTS.keys())
        )
    client = await state.get_or_create_client(key)
    return client, key


def _data_url_refusal(data_url: str, client: SDMXProgressiveClient, ep_key: str) -> str | None:
    """Why the gateway must not fetch ``data_url`` for endpoint ``ep_key``, or None when it may.

    The gateway is public and fetches the URLs it is given, so a URL outside the
    endpoint's origin would let callers reach arbitrary hosts (internal services,
    cloud metadata). The check is a plain prefix match on ``scheme://host[:port]/``
    rather than a URL parse, so parser differences ("@" in the authority, a host
    suffix like ``.evil.com``) cannot slip another host past it.
    """
    from urllib.parse import urlsplit

    from config import SDMX_ENDPOINTS

    def origin(url: str) -> str:
        parts = urlsplit(url)
        return (parts.scheme + "://" + parts.netloc + "/").lower()

    if data_url.lower().startswith(origin(client.base_url)):
        return None
    owner = next(
        (key for key, cfg in SDMX_ENDPOINTS.items() if data_url.lower().startswith(origin(cfg["base_url"]))),
        None,
    )
    if owner is not None:
        return (
            "Error: data_url belongs to endpoint " + owner + ", not " + ep_key
            + ". Call again with endpoint='" + owner + "'."
        )
    return (
        "Error: refused to fetch data_url: it must start with the " + ep_key
        + " endpoint's address (" + origin(client.base_url) + ")."
    )


def _build_mismatch_hint(
    state: GatewayState,
    resolved_endpoint: str,
    dataflow_id: str | None,
) -> str:
    """
    Build a self-correcting hint for an LLM that hit an empty/404 result.

    Priority order:
      1. Registry has seen `dataflow_id` on a different endpoint -> name it
         and suggest `endpoint='<key>'`.
      2. `dataflow_id` has a `@` in it (OECD `DSD@DF` convention) ->
         the endpoint is probably correct but the agent is missing the
         sub-agency. Steer toward `agency_id=`, not `endpoint=`.
      3. Otherwise -> generic "Registered endpoints: ..." fallback.

    Most callers should use `_maybe_mismatch_hint`, which decides whether
    emitting a hint is warranted based on the error signature.
    """
    from config import SDMX_ENDPOINTS

    if dataflow_id is not None:
        snapshot = state.snapshot_known_dataflows()
        known_elsewhere = [
            ep for ep, flows in snapshot.items()
            if ep != resolved_endpoint and dataflow_id in flows
        ]
        if known_elsewhere:
            target = known_elsewhere[0]
            return (
                "Dataflow '" + dataflow_id + "' not found on endpoint '"
                + resolved_endpoint + "'. Known on: " + str(known_elsewhere)
                + ". Pass endpoint='" + target
                + "' to target it directly."
            )

        if "@" in dataflow_id:
            return (
                "Dataflow '" + dataflow_id + "' not found on endpoint '"
                + resolved_endpoint + "'. The '@' in the id is OECD's "
                "DSD@DF convention, which means the flow is owned by a "
                "sub-agency (e.g. 'OECD.STI.STP', 'OECD.EDU.IMEP'), not "
                "bare '" + resolved_endpoint + "'. The gateway already "
                "retries with agency='all' on 404 — if you still see this "
                "hint, the id itself is wrong. Call list_dataflows("
                "endpoint='" + resolved_endpoint + "') and read the "
                "'agency' field on each entry to confirm both the id and "
                "the sub-agency, then retry with agency_id=<sub-agency>. "
                "Do not switch endpoints."
            )

    valid = list(SDMX_ENDPOINTS.keys())
    return (
        "Not found on endpoint '" + resolved_endpoint
        + "'. Registered endpoints: " + str(valid)
        + ". Pass endpoint=<key> to target a different provider."
    )


def _register_dataflow_if_possible(
    ctx: Context[Any, Any] | None,
    endpoint_key: str,
    dataflow_id: str | None,
) -> None:
    """Record that dataflow_id exists on endpoint_key for future mismatch hints."""
    if dataflow_id is None:
        return
    app_ctx = get_app_context(ctx)
    if app_ctx is None:
        return
    app_ctx.state.register_dataflow(endpoint_key, dataflow_id)


_NOT_FOUND_SIGNALS = ("404", "not found", "no such", "unknown dataflow", "204")


def _extend_with_pair_hints(
    bucket: list[str],
    ctx: Context[Any, Any] | None,
    endpoint_a: str,
    dataflow_id_a: str | None,
    endpoint_b: str,
    dataflow_id_b: str | None,
    error_message: str,
) -> None:
    """
    Append per-dataflow mismatch hints for two-dataflow tools like
    compare_dataflow_dimensions. Each side is evaluated independently;
    only sides with a usable hint contribute a line.
    """
    hint_a = _maybe_mismatch_hint(ctx, endpoint_a, dataflow_id_a, error_message)
    if hint_a:
        bucket.append("A: " + hint_a)
    hint_b = _maybe_mismatch_hint(ctx, endpoint_b, dataflow_id_b, error_message)
    if hint_b:
        bucket.append("B: " + hint_b)


def _owner_and_flow(dataflow_id: str, agency_id: str | None) -> tuple[str | None, str]:
    """(agency, id) of a dataflow given as "ID" or, as find_data writes it, "AGENCY,ID"."""
    parts = dataflow_id.split(",")
    return (parts[0], parts[1]) if len(parts) > 1 else (agency_id, dataflow_id)


def _is_listed(ctx: Context[Any, Any] | None, tool: str) -> bool:
    """Whether the caller's tool list shows `tool`, so that hints name only tools it can see."""
    try:
        request = ctx.request_context if ctx is not None else None
    except (AttributeError, ValueError):  # called outside a request
        request = None
    return tool in listed_names(tool_profile(request), set(CODE_MODE_TOOLS) | set(CORE_TOOLS))


def _maybe_mismatch_hint(
    ctx: Context[Any, Any] | None,
    resolved_endpoint: str,
    dataflow_id: str | None,
    error_message: str,
) -> str | None:
    """
    Return a mismatch hint when an error looks like a wrong-endpoint mishap.

    Emits a hint in two cases:
      1. The dataflow is registered on a different endpoint
         (we can confidently point the caller at the right provider).
      2. The error message contains a not-found signal (404, "not found", etc.)
         and we have an AppContext — the generic hint is still useful.

    Returns None when no hint is warranted (network errors, auth failures,
    unknown dataflow never seen on any endpoint, etc.) to avoid misleading
    the caller.
    """
    if dataflow_id is None:
        return None
    app_ctx = get_app_context(ctx)
    if app_ctx is None:
        return None
    state = app_ctx.state
    snapshot = state.snapshot_known_dataflows()
    known_elsewhere = any(
        ep != resolved_endpoint and dataflow_id in flows
        for ep, flows in snapshot.items()
    )
    low = (error_message or "").lower()
    looks_like_not_found = any(s in low for s in _NOT_FOUND_SIGNALS)
    if known_elsewhere or looks_like_not_found:
        return _build_mismatch_hint(state, resolved_endpoint, dataflow_id)
    return None


# =============================================================================
# Discovery Tools
# =============================================================================


def _normalise_keywords_input(keywords: str | list[str] | None) -> list[str] | None:
    """Accept MCP keyword input as either a string or a list of strings."""
    if keywords is None:
        return None
    if isinstance(keywords, str):
        parts = [part.strip() for part in keywords.replace(",", " ").split()]
        return [part for part in parts if part] or None
    return [keyword for keyword in keywords if keyword]


@mcp.tool(annotations=_READ_ONLY_QUERY)
async def list_dataflows(
    keywords: str | list[str] | None = None,
    agency_id: str | None = None,
    limit: int = 10,
    offset: int = 0,
    endpoint: str | None = None,
    fresh: bool = False,
    ctx: Context[Any, Any] | None = None,
) -> DataflowListResult:
    """
    Find dataflows (datasets) by keyword. The usual first step.

    Args:
        keywords: Words to match in id, name or description; several widen the search
        agency_id: Only when the agency differs from the provider's own
        limit, offset: Paging
        endpoint: Provider key for this call, e.g. "ECB"; default: the server's
        fresh: Skip the cache, to prove the provider is reachable now

    Returns:
        Matching dataflows with id, owning agency and name
    """
    from config import get_dataflow_agency
    from tools.sdmx_tools import list_dataflows as list_dataflows_impl

    client, ep_key = await _resolve_client(ctx, endpoint)
    user_provided_agency = agency_id is not None
    agency_id = agency_id or client.agency_id
    normalized_keywords = _normalise_keywords_input(keywords)

    if not user_provided_agency:
        df_agency = get_dataflow_agency(ep_key)
        if df_agency:
            agency_id = df_agency

    result = await list_dataflows_impl(
        client, normalized_keywords, agency_id, limit, offset, ctx, fresh=fresh
    )

    # Convert to structured output
    if "error" in result:
        # Return minimal result on error
        return DataflowListResult(
            discovery_level="overview",
            agency_id=agency_id,
            total_found=0,
            showing=0,
            offset=offset,
            limit=limit,
            keywords=keywords,
            dataflows=[],
            pagination=PaginationInfo(
                has_more=False, next_offset=None, total_pages=0, current_page=1
            ),
            next_step=f"Error: {result['error']}",
        )

    # Build structured result
    dataflows = [
        DataflowSummary(
            id=df["id"],
            # Carried explicitly: DataflowSummary.agency defaults to "", so
            # omitting it reports every dataflow as agency-less rather than
            # failing. OECD publishes under sub-agencies and mirrors flows owned
            # by other agencies, so this cannot be inferred from the endpoint.
            agency=df.get("agency", ""),
            name=df["name"],
            description=df.get("description", ""),
            structure_url=df.get("structure_url"),
        )
        for df in result.get("dataflows", [])
    ]

    app_ctx = get_app_context(ctx)
    if app_ctx is not None:
        state = app_ctx.state
        for df in result.get("dataflows", []):
            state.register_dataflow(ep_key, df["id"])

    pagination = PaginationInfo(
        has_more=result.get("pagination", {}).get("has_more", False),
        next_offset=result.get("pagination", {}).get("next_offset"),
        total_pages=result.get("pagination", {}).get("total_pages", 0),
        current_page=result.get("pagination", {}).get("current_page", 1),
    )

    filter_info = None
    if result.get("filter_info"):
        fi = result["filter_info"]
        filter_info = FilterInfo(
            keywords_used=fi.get("keywords_used", []),
            total_before_filter=fi.get("total_before_filter", 0),
            total_after_filter=fi.get("total_after_filter", 0),
            filter_reduced_by=fi.get("filter_reduced_by", 0),
        )

    return DataflowListResult(
        discovery_level=result.get("discovery_level", "overview"),
        agency_id=result.get("agency_id", agency_id),
        total_found=result.get("total_found", len(dataflows)),
        showing=result.get("showing", len(dataflows)),
        offset=result.get("offset", offset),
        limit=result.get("limit", limit),
        keywords=result.get("keywords"),
        dataflows=dataflows,
        pagination=pagination,
        filter_info=filter_info,
        next_step=result.get("next_step", "Use get_dataflow_structure() to explore a dataflow"),
    )


@mcp.tool(annotations=_READ_ONLY_QUERY)
async def get_dataflow_structure(
    dataflow_id: str,
    agency_id: str | None = None,
    endpoint: str | None = None,
    include_availability: bool = False,
    ctx: Context[Any, Any] | None = None,
) -> DataflowStructureResult:
    """
    Get a dataflow's dimensions in key order, its attributes and its measure.

    Args:
        dataflow_id: The dataflow
        agency_id: Owning agency as given by list_dataflows
        endpoint: Provider key for this call; default: the server's
        include_availability: Also return the codes that have data in each
            dimension and the time range. Recommended: it saves a later call.

    Returns:
        Structure, plus `availability` when asked for
    """
    from tools.sdmx_tools import get_dataflow_structure as get_structure_impl

    client, ep_key = await _resolve_client(ctx, endpoint)
    agency_id = agency_id or client.agency_id

    availability: DataAvailabilityResult | None = None
    if include_availability:
        # Independent upstream requests: fetch them together, so the call costs
        # the slower of the two rather than their sum.
        result, availability = await asyncio.gather(
            get_structure_impl(client, dataflow_id, agency_id, ctx),
            get_data_availability(
                dataflow_id=dataflow_id, agency_id=agency_id, endpoint=endpoint, ctx=ctx
            ),
        )
    else:
        result = await get_structure_impl(client, dataflow_id, agency_id, ctx)

    if "error" in result:
        # Return minimal structure on error
        next_steps = [f"Error: {result['error']}"]
        hint = _maybe_mismatch_hint(ctx, ep_key, dataflow_id, result["error"])
        if hint:
            next_steps.append(hint)
        return DataflowStructureResult(
            discovery_level="structure",
            dataflow=DataflowInfo(
                id=dataflow_id,
                name=f"Error loading {dataflow_id}",
                description=result["error"],
                version="latest",
            ),
            structure=StructureInfo(
                id="unknown",
                key_template="",
                key_example="",
                dimensions=[],
                attributes=[],
                measure=None,
            ),
            next_steps=next_steps,
        )

    # Build structured result from simplified response
    dataflow = DataflowInfo(
        id=dataflow_id,
        # The agency the dataflow was resolved under. Needed to build structure
        # and data URLs for providers that publish under sub-agencies.
        agency=result.get("agency_id", ""),
        name=result.get("dataflow_name", ""),
        description="",
        version="latest",
        structure_url=result.get("structure_url"),
    )

    struct_data = result.get("structure", {})
    dimensions = [
        DimensionInfo(
            id=dim.get("id", ""),
            position=dim.get("position", 0),
            type=dim.get("type", "Dimension"),
            codelist=dim.get("codelist"),
        )
        for dim in struct_data.get("dimensions", [])
    ]

    structure = StructureInfo(
        id=struct_data.get("id", ""),
        agency=struct_data.get("agency", ""),
        version=struct_data.get("version", ""),
        key_template=struct_data.get("key_template", ""),
        key_example=struct_data.get("key_example", ""),
        dimensions=dimensions,
        attributes=struct_data.get("attributes", []),
        measure=struct_data.get("measure"),
    )

    next_steps = result.get("next_steps", [])
    if not _is_listed(ctx, "get_observations"):
        next_steps = [step for step in next_steps if "get_observations" not in step]
    if availability is not None and availability.has_constraint:
        # These lines and hints repeat what the attached availability answers.
        availability.interpretation = []
        availability.recommendation = None
        next_steps = [step for step in next_steps if "get_data_availability" not in step]

    _register_dataflow_if_possible(ctx, ep_key, dataflow_id)
    return DataflowStructureResult(
        discovery_level=result.get("discovery_level", "structure"),
        dataflow=dataflow,
        structure=structure,
        next_steps=next_steps,
        availability=availability,
    )


@mcp.tool(annotations=_READ_ONLY_QUERY)
async def get_codelist(
    codelist_id: str,
    agency_id: str | None = None,
    version: str = "latest",
    search_term: str | None = None,
    endpoint: str | None = None,
    ctx: Context[Any, Any] | None = None,
) -> dict[str, Any]:
    """
    Get the codes of a codelist by its id.

    To find codes for a query, prefer get_dimension_codes.

    Args:
        codelist_id: The codelist
        agency_id, version: Its owner and version
        search_term: Keep only codes whose id or name contains this
        endpoint: Provider key for this call; default: the server's

    Returns:
        Codes with id and name
    """
    client, ep_key = await _resolve_client(ctx, endpoint)
    agency_id = agency_id or client.agency_id
    result = await client.browse_codelist(codelist_id, agency_id, version, search_term)
    return result


@mcp.tool(annotations=_READ_ONLY_QUERY)
async def get_dimension_codes(
    dataflow_id: str,
    dimension_id: str,
    limit: int = 50,
    offset: int = 0,
    agency_id: str | None = None,
    endpoint: str | None = None,
    ctx: Context[Any, Any] | None = None,
) -> DimensionCodesResult:
    """
    Get the codes and names allowed in one dimension of a dataflow.

    Use it when code ids alone are not clear.

    Args:
        dataflow_id: The dataflow
        dimension_id: The dimension
        limit, offset: Paging
        agency_id: Owning agency as given by list_dataflows
        endpoint: Provider key for this call; default: the server's

    Returns:
        Codes with id and name, and the total count
    """
    from tools.sdmx_tools import get_dimension_codes as get_codes_impl

    client, ep_key = await _resolve_client(ctx, endpoint)
    agency_id = agency_id or client.agency_id

    result = await get_codes_impl(client, dataflow_id, dimension_id, agency_id, limit, offset, ctx)

    if "error" in result:
        usage = f"Error: {result['error']}"
        hint = _maybe_mismatch_hint(ctx, ep_key, dataflow_id, result["error"])
        if hint:
            usage = usage + "\n" + hint
        return DimensionCodesResult(
            discovery_level="codes",
            dataflow_id=dataflow_id,
            dimension_id=dimension_id,
            position=0,
            codelist_id=None,
            total_codes=0,
            showing=0,
            search_term=None,
            codes=[],
            usage=usage,
            example_keys=[],
        )

    codes = [
        CodeInfo(
            id=code.get("id", ""),
            name=code.get("name", ""),
            description=code.get("description"),
        )
        for code in result.get("codes", [])
    ]

    _register_dataflow_if_possible(ctx, ep_key, dataflow_id)
    return DimensionCodesResult(
        discovery_level=result.get("discovery_level", "codes"),
        dataflow_id=result.get("dataflow_id", dataflow_id),
        dimension_id=result.get("dimension_id", dimension_id),
        position=result.get("position", 0),
        codelist_id=result.get("codelist_id"),
        total_codes=result.get("total_codes", len(codes)),
        showing=result.get("showing", len(codes)),
        search_term=None,
        codes=codes,
        usage=result.get("usage", result.get("next_step", "")),
        example_keys=result.get("example_keys", []),
    )


# =============================================================================
# Code Usage Discovery Tools
# =============================================================================


class CodeUsageInfo(BaseModel):
    """Information about a single code's usage."""

    code: str = Field(description="The code being checked")
    is_used: bool = Field(description="Whether this code has actual data")
    dimension_id: str | None = Field(default=None, description="Dimension where code is used")


class CodeUsageResult(BaseModel):
    """Result from get_code_usage() tool."""

    discovery_level: str = Field(default="code_usage", description="Discovery workflow level")
    dataflow_id: str = Field(description="Dataflow checked")
    dimension_id: str | None = Field(default=None, description="Dimension checked (if specific)")
    constraint_id: str | None = Field(default=None, description="Actual constraint used")
    codes_checked: list[CodeUsageInfo] = Field(description="Usage status for each code")
    summary: dict[str, int] = Field(description="Summary counts: total_checked, used, unused")
    all_used_codes: dict[str, list[str]] | None = Field(
        default=None,
        description="All codes with actual data per dimension (if no specific codes requested)",
    )
    interpretation: list[str] = Field(description="Human-readable explanation")
    api_calls_made: int = Field(default=1, description="Number of API calls made")


class CrossDataflowUsageInfo(BaseModel):
    """Information about code usage across dataflows."""

    dataflow_id: str = Field(description="Dataflow ID")
    dataflow_version: str | None = Field(
        default=None, description="Dataflow version from ConstraintAttachment"
    )
    dataflow_name: str | None = Field(default=None, description="Dataflow name (if available)")
    dimension_id: str | None = Field(
        default=None, description="Dimension where code is used, when no dimension filter was given"
    )
    is_used: bool = Field(description="Whether code has actual data in this dataflow")


class CrossDataflowCodeUsageResult(BaseModel):
    """Result from find_code_usage_across_dataflows() tool."""

    discovery_level: str = Field(default="cross_dataflow_usage", description="Discovery level")
    dimension_id: str | None = Field(
        default=None, description="Dimension filter (None = searched all dimensions)"
    )
    code: str = Field(description="Code checked")
    total_dataflows_checked: int = Field(description="Dataflows checked for actual usage")
    dataflows_with_data: list[CrossDataflowUsageInfo] = Field(
        description="Dataflows where code has actual data"
    )
    summary: dict[str, int] = Field(
        description="Summary: dataflows_checked, with_data, without_data"
    )
    interpretation: list[str] = Field(description="Human-readable explanation")
    api_calls_made: int = Field(description="Number of API calls made")


@mcp.tool(annotations=_READ_ONLY_QUERY)
async def get_code_usage(
    dataflow_id: str,
    codes: list[str] | None = None,
    dimension_id: str | None = None,
    agency_id: str | None = None,
    endpoint: str | None = None,
    ctx: Context[Any, Any] | None = None,
) -> CodeUsageResult:
    """
    Check which codes actually have data in one dataflow, without querying data.

    Args:
        dataflow_id: The dataflow
        codes: Codes to check; omit to list every code with data
        dimension_id: Limit the check to one dimension
        agency_id: Owning agency as given by list_dataflows
        endpoint: Provider key for this call; default: the server's

    Returns:
        Usage of each code, or all used codes by dimension
    """
    client, ep_key = await _resolve_client(ctx, endpoint)
    agency = agency_id or client.agency_id
    api_calls = 0

    if ctx:
        await ctx.info("Checking code usage for " + dataflow_id + "...")

    try:
        info, fetch_calls = await _fetch_constraint_info(
            client, dataflow_id, agency, endpoint_key=ep_key
        )
        api_calls += fetch_calls

        if not info.used_codes:
            interpretation = [
                "No ContentConstraint found for " + dataflow_id + ".",
                "Cannot efficiently determine code usage.",
            ]
            # Empty message = only surface the sharp (known-elsewhere) hint;
            # don't emit the generic "Registered endpoints: ..." text, which
            # would fire on every legitimately constraint-less dataflow.
            hint = _maybe_mismatch_hint(ctx, ep_key, dataflow_id, "")
            if hint:
                interpretation.append(hint)
            return CodeUsageResult(
                dataflow_id=dataflow_id,
                dimension_id=dimension_id,
                constraint_id=None,
                codes_checked=[],
                summary={"total_checked": 0, "used": 0, "unused": 0},
                all_used_codes=None,
                interpretation=interpretation,
                api_calls_made=api_calls,
            )

        constraint_id = info.constraint_id or ""
        constraint_type = info.constraint_type or "Actual"

        # Convert sets to sorted lists
        all_used_codes: dict[str, list[str]] = {
            dim_id: sorted(code_set)
            for dim_id, code_set in info.used_codes.items()
        }

        # Check specific codes if provided
        codes_checked: list[CodeUsageInfo] = []

        if codes:
            if dimension_id:
                used_in_dim = info.used_codes.get(dimension_id, set())
                for code in codes:
                    codes_checked.append(
                        CodeUsageInfo(
                            code=code, is_used=code in used_in_dim, dimension_id=dimension_id
                        )
                    )
            else:
                for code in codes:
                    found_in = None
                    for dim_id, dim_codes in info.used_codes.items():
                        if code in dim_codes:
                            found_in = dim_id
                            break
                    codes_checked.append(
                        CodeUsageInfo(
                            code=code, is_used=found_in is not None, dimension_id=found_in
                        )
                    )

        used_count = sum(1 for c in codes_checked if c.is_used)
        summary = {
            "total_checked": len(codes_checked),
            "used": used_count,
            "unused": len(codes_checked) - used_count,
        }

        interpretation = [
            "**Dataflow:** " + dataflow_id,
            "**Constraint:** " + constraint_id + " (" + constraint_type + ")",
        ]
        if constraint_type == "Allowed":
            interpretation.append(
                "**Note:** Using Allowed constraint (permitted codes, not confirmed in data)."
            )
        if codes:
            interpretation.append(
                "**Codes checked:** " + str(len(codes))
                + " - " + str(used_count) + " used, "
                + str(len(codes) - used_count) + " unused"
            )
        else:
            interpretation.append("**Codes with data by dimension:**")
            for dim_id, dim_codes in sorted(all_used_codes.items()):
                interpretation.append("  - " + dim_id + ": " + str(len(dim_codes)) + " codes")

        _register_dataflow_if_possible(ctx, ep_key, dataflow_id)
        return CodeUsageResult(
            dataflow_id=dataflow_id,
            dimension_id=dimension_id,
            constraint_id=constraint_id,
            codes_checked=codes_checked,
            summary=summary,
            all_used_codes=all_used_codes if not codes else None,
            interpretation=interpretation,
            api_calls_made=api_calls,
        )

    except Exception as e:
        logger.exception("Failed to check code usage")
        interpretation = ["Error: " + str(e)]
        hint = _maybe_mismatch_hint(ctx, ep_key, dataflow_id, str(e))
        if hint:
            interpretation.append(hint)
        return CodeUsageResult(
            dataflow_id=dataflow_id,
            dimension_id=dimension_id,
            constraint_id=None,
            codes_checked=[],
            summary={"total_checked": 0, "used": 0, "unused": 0},
            all_used_codes=None,
            interpretation=interpretation,
            api_calls_made=api_calls,
        )


class TimeAvailabilityResult(BaseModel):
    """Result from check_time_availability() tool."""

    discovery_level: str = Field(default="time_availability")
    dataflow_id: str = Field(description="Dataflow checked")
    query_period: str = Field(description="Period that was queried")
    implied_frequency: str = Field(description="Implied frequency: A, S, Q, M, W, or D")
    query_start: str = Field(description="Start of query period (ISO date)")
    query_end: str = Field(description="End of query period (ISO date)")
    availability: str = Field(
        description="'no' (ruled out), 'plausible' (worth querying), "
        "or 'plausible_different_frequency' (data exists but at different granularity)"
    )
    available_frequencies: list[str] = Field(description="FREQ codes from the constraint")
    constraint_time_start: str | None = Field(
        default=None, description="Earliest date in constraint TimeRange"
    )
    constraint_time_end: str | None = Field(
        default=None, description="Latest date in constraint TimeRange"
    )
    overlap: str = Field(description="Time overlap: 'full', 'partial', or 'none'")
    interpretation: list[str] = Field(description="Step-by-step reasoning")
    recommendation: str = Field(description="Suggested next action")
    api_calls_made: int = Field(default=1, description="Number of API calls made")


@mcp.tool(annotations=_READ_ONLY_QUERY)
async def check_time_availability(
    dataflow_id: str,
    query_period: str,
    agency_id: str | None = None,
    endpoint: str | None = None,
    ctx: Context[Any, Any] | None = None,
) -> TimeAvailabilityResult:
    """
    Check whether a dataflow can have data for a period.

    Args:
        dataflow_id: The dataflow
        query_period: e.g. "2010", "2010-Q1", "2010-01"
        agency_id: Owning agency as given by list_dataflows
        endpoint: Provider key for this call; default: the server's

    Returns:
        "no" (ruled out), "plausible" (worth querying, not guaranteed) or
        "plausible_different_frequency", with the reason
    """
    from datetime import date as date_type

    from utils import classify_time_overlap, parse_query_period

    client, ep_key = await _resolve_client(ctx, endpoint)
    agency = agency_id or client.agency_id
    api_calls = 0

    if ctx:
        await ctx.info("Checking time availability for " + dataflow_id + " period " + query_period + "...")

    # Parse the query period
    try:
        q_start, q_end, implied_freq = parse_query_period(query_period)
    except ValueError as exc:
        return TimeAvailabilityResult(
            dataflow_id=dataflow_id,
            query_period=query_period,
            implied_frequency="?",
            query_start="",
            query_end="",
            availability="no",
            available_frequencies=[],
            overlap="none",
            interpretation=["Invalid period format: " + str(exc)],
            recommendation="Fix the period format and try again. "
            "Valid examples: 2010, 2010-Q1, 2010-01, 2010-M01, 2010-W01, 2010-01-15",
        )

    try:
        info, fetch_calls = await _fetch_constraint_info(
            client, dataflow_id, agency, endpoint_key=ep_key
        )
        api_calls += fetch_calls

        if not info.used_codes and info.time_start is None:
            interpretation = [
                "No ContentConstraint found for " + dataflow_id + ".",
                "Cannot determine time availability from metadata alone.",
            ]
            # Empty message surfaces only the sharp hint if the dataflow is
            # known on a different endpoint; no generic noise for plain
            # constraint-less dataflows.
            hint = _maybe_mismatch_hint(ctx, ep_key, dataflow_id, "")
            if hint:
                interpretation.append(hint)
            return TimeAvailabilityResult(
                dataflow_id=dataflow_id,
                query_period=query_period,
                implied_frequency=implied_freq,
                query_start=q_start.isoformat(),
                query_end=q_end.isoformat(),
                availability="no",
                available_frequencies=[],
                overlap="none",
                interpretation=interpretation,
                recommendation="No constraint available. Use get_data_availability() or query the data directly.",
                api_calls_made=api_calls,
            )

        # Extract FREQ values from used_codes
        available_freqs = sorted(info.used_codes.get("FREQ", set()))

        # Parse time range from _ConstraintInfo
        time_start: date_type | None = None
        time_end: date_type | None = None
        if info.time_start:
            try:
                time_start = date_type.fromisoformat(info.time_start[:10])
            except (ValueError, TypeError):
                pass
        if info.time_end:
            try:
                time_end = date_type.fromisoformat(info.time_end[:10])
            except (ValueError, TypeError):
                pass

        # Determine overlap
        if time_start is not None and time_end is not None:
            overlap = classify_time_overlap(q_start, q_end, time_start, time_end)
        else:
            # No time range in constraint — can't rule out on time
            overlap = "full"

        # Determine frequency match
        freq_match = len(available_freqs) == 0 or implied_freq in available_freqs

        # Build interpretation
        interpretation: list[str] = [
            "**Dataflow:** " + dataflow_id,
            "**Query period:** " + query_period + " -> " + q_start.isoformat() + " to " + q_end.isoformat() + " (implied freq: " + implied_freq + ")",
        ]

        if time_start and time_end:
            interpretation.append(
                "**Constraint time range:** " + time_start.isoformat() + " to " + time_end.isoformat()
            )
        else:
            interpretation.append("**Constraint time range:** not specified")

        if available_freqs:
            interpretation.append("**Available frequencies:** " + ", ".join(available_freqs))
        else:
            interpretation.append("**Available frequencies:** unconstrained (FREQ not in constraint)")

        interpretation.append("**Time overlap:** " + overlap)
        interpretation.append("**Frequency match:** " + ("yes" if freq_match else "no"))

        if info.constraint_type == "Allowed":
            interpretation.append(
                "**Note:** Using Allowed constraint (permitted values, not confirmed in data)."
            )

        # Decision logic
        if overlap == "none":
            availability = "no"
            if time_start and time_end:
                recommendation = (
                    "No data for " + query_period + ". "
                    "Available range: " + time_start.isoformat() + " to " + time_end.isoformat() + "."
                )
            else:
                recommendation = "Period outside available range."
        elif freq_match:
            availability = "plausible"
            freq_label = implied_freq + " data" if available_freqs else "Data"
            if overlap == "partial":
                recommendation = (
                    query_period + " partially overlaps the constraint range"
                    + (" (" + time_start.isoformat() + " to " + time_end.isoformat() + ")" if time_start and time_end else "")
                    + ". Data might exist for the covered portion. Query to confirm."
                )
            else:
                recommendation = (
                    freq_label + " exists in range"
                    + (" " + time_start.isoformat() + " to " + time_end.isoformat() if time_start and time_end else "")
                    + "; " + query_period + " falls within. Query to confirm."
                )
        else:
            availability = "plausible_different_frequency"
            recommendation = (
                "No " + implied_freq + " data exists. "
                "Available frequencies: " + ", ".join(available_freqs) + ". "
                "Data spans this time window but at different granularity. Try a different frequency."
            )

        _register_dataflow_if_possible(ctx, ep_key, dataflow_id)
        return TimeAvailabilityResult(
            dataflow_id=dataflow_id,
            query_period=query_period,
            implied_frequency=implied_freq,
            query_start=q_start.isoformat(),
            query_end=q_end.isoformat(),
            availability=availability,
            available_frequencies=available_freqs,
            constraint_time_start=time_start.isoformat() if time_start else None,
            constraint_time_end=time_end.isoformat() if time_end else None,
            overlap=overlap,
            interpretation=interpretation,
            recommendation=recommendation,
            api_calls_made=api_calls,
        )

    except Exception as e:
        logger.exception("Failed to check time availability")
        interpretation = ["Error: " + str(e)]
        hint = _maybe_mismatch_hint(ctx, ep_key, dataflow_id, str(e))
        if hint:
            interpretation.append(hint)
        return TimeAvailabilityResult(
            dataflow_id=dataflow_id,
            query_period=query_period,
            implied_frequency=implied_freq,
            query_start=q_start.isoformat(),
            query_end=q_end.isoformat(),
            availability="no",
            available_frequencies=[],
            overlap="none",
            interpretation=interpretation,
            recommendation="Error checking time availability. Try get_data_availability() instead.",
            api_calls_made=api_calls,
        )


@mcp.tool(annotations=_READ_ONLY_QUERY)
async def find_code_usage_across_dataflows(
    code: str,
    dimension_id: str | None = None,
    agency_id: str | None = None,
    endpoint: str | None = None,
    ctx: Context[Any, Any] | None = None,
) -> CrossDataflowCodeUsageResult:
    """
    Find every dataflow that has data for a code, e.g. all datasets on a country.

    Args:
        code: The code, e.g. "FJ"
        dimension_id: Where to look, e.g. "GEO_PICT"; omit for all dimensions
        agency_id: Only when the agency differs from the provider's own
        endpoint: Provider key for this call; default: the server's. Supported
            by SPC, UNICEF and ECB (ECB lists permitted codes, not actual data)

    Returns:
        Ids of the dataflows with data; this can be a long list
    """
    import xml.etree.ElementTree as ET

    from config import get_constraint_strategy
    from utils import SDMX_NAMESPACES

    client, ep_key = await _resolve_client(ctx, endpoint)
    agency = agency_id or client.agency_id
    ns = SDMX_NAMESPACES
    api_calls = 0

    bulk_strategy = get_constraint_strategy(ep_key, "bulk")

    if bulk_strategy is None:
        return CrossDataflowCodeUsageResult(
            dimension_id=dimension_id,
            code=code,
            total_dataflows_checked=0,
            dataflows_with_data=[],
            summary={"dataflows_checked": 0, "with_data": 0, "without_data": 0},
            interpretation=[
                "**Endpoint " + ep_key + " does not support bulk cross-dataflow search.**",
                "",
                "Alternative: use get_code_usage(dataflow_id, codes=['"
                + code + "']) to check individual dataflows.",
            ],
            api_calls_made=0,
        )

    if ctx:
        await ctx.info("Searching all constraints for code '" + code + "' (" + ep_key + ")...")

    headers = {"Accept": "application/vnd.sdmx.structure+xml;version=2.1"}

    try:
        session = await client._get_session()

        # Build URL based on bulk strategy
        if bulk_strategy == "contentconstraint":
            constraints_url = (
                client.base_url + "/contentconstraint/"
                + agency + "/all/latest?detail=full"
            )
        elif bulk_strategy == "availableconstraint":
            constraints_url = (
                client.base_url + "/availableconstraint/all/all/all/all"
            )
        else:
            return CrossDataflowCodeUsageResult(
                dimension_id=dimension_id,
                code=code,
                total_dataflows_checked=0,
                dataflows_with_data=[],
                summary={"dataflows_checked": 0, "with_data": 0, "without_data": 0},
                interpretation=[
                    "Unknown bulk strategy: " + str(bulk_strategy),
                ],
                api_calls_made=0,
            )

        resp = await session.get(constraints_url, headers=headers, timeout=120)
        resp.raise_for_status()
        api_calls += 1

        root = ET.fromstring(resp.content)

        # Find constraints that contain this code.
        # Prefer Actual, but also search Allowed (e.g. ECB only has Allowed).
        dataflows_with_data: list[CrossDataflowUsageInfo] = []
        constraints_searched = 0
        constraint_type_used = None

        # Grab the state once so we can register each matched dataflow
        # on the resolved endpoint without re-fetching per iteration.
        _app_ctx = get_app_context(ctx)
        _state = _app_ctx.state if _app_ctx is not None else None

        # Two passes: first Actual, then Allowed (if no Actual found)
        for target_type in ("Actual", "Allowed"):
            found_any = False
            for constraint in root.findall(".//str:ContentConstraint", ns):
                ctype = constraint.get("type", "")
                if ctype != target_type:
                    continue

                found_any = True
                constraints_searched += 1
                constraint_id = constraint.get("id", "")

                # Extract dataflow reference from ConstraintAttachment
                dataflow_id_val = None
                dataflow_version = None
                dataflow_name = None

                for df_elem in constraint.findall(
                    ".//str:ConstraintAttachment/str:Dataflow", ns
                ):
                    for df_ref in df_elem.findall("./Ref", ns):
                        dataflow_id_val = df_ref.get("id")
                        dataflow_version = df_ref.get("version")
                        break
                    if not dataflow_id_val:
                        for child in df_elem:
                            tag = child.tag.split("}")[-1] if "}" in child.tag else child.tag
                            if tag == "Ref":
                                dataflow_id_val = child.get("id")
                                dataflow_version = child.get("version")
                                break
                    if dataflow_id_val:
                        break

                # Fallback: extract from constraint ID pattern
                if not dataflow_id_val:
                    if constraint_id.startswith("CR_A_"):
                        dataflow_id_val = constraint_id[5:]
                    elif constraint_id.startswith("CCA_"):
                        dataflow_id_val = constraint_id[4:]
                    elif constraint_id.startswith("CON_"):
                        dataflow_id_val = "DF_" + constraint_id[4:]

                if not dataflow_id_val:
                    continue

                # Search CubeRegions for the code
                found_in_dim = None
                for cube_region in constraint.findall(".//str:CubeRegion", ns):
                    if cube_region.get("include", "true") != "true":
                        continue
                    for key_value in cube_region.findall(".//com:KeyValue", ns):
                        dim_id = key_value.get("id", "")
                        if dimension_id and dim_id != dimension_id:
                            continue
                        for value in key_value.findall("./com:Value", ns):
                            if value.text == code:
                                found_in_dim = dim_id
                                break
                        if found_in_dim:
                            break
                    if found_in_dim:
                        break

                if found_in_dim:
                    if not dataflow_name:
                        name_elem = constraint.find("./com:Name", ns)
                        # .Stat names constraints "Availability (A) for DF_X": the id again.
                        if (
                            name_elem is not None
                            and name_elem.text
                            and dataflow_id_val not in name_elem.text
                        ):
                            dataflow_name = name_elem.text
                    dataflows_with_data.append(
                        CrossDataflowUsageInfo(
                            dataflow_id=dataflow_id_val,
                            dataflow_version=dataflow_version,
                            dataflow_name=dataflow_name,
                            dimension_id=None if dimension_id else found_in_dim,
                            is_used=True,
                        )
                    )
                    if _state is not None:
                        _state.register_dataflow(ep_key, dataflow_id_val)

            if found_any:
                constraint_type_used = target_type
                break  # Don't fall through to Allowed if Actual had constraints

        summary = {
            "dataflows_checked": constraints_searched,
            "with_data": len(dataflows_with_data),
            "without_data": constraints_searched - len(dataflows_with_data),
        }

        interpretation = []
        if dimension_id:
            interpretation.append("**Dimension filter:** " + dimension_id)
        else:
            interpretation.append("**Searched all dimensions (no filter)**")

        constraint_label = constraint_type_used or "no"
        interpretation.extend([
            "**Code:** " + code,
            "",
            "**Search method:** Single API call — "
            + str(constraints_searched) + " " + constraint_label
            + " constraints (" + ep_key + ")",
            "**API calls made:** " + str(api_calls),
            "",
        ])

        if constraint_type_used == "Allowed":
            interpretation.append(
                "**Note:** Using Allowed constraints (permitted codes, not confirmed in data). "
                "Results show what the schema allows, not what data actually exists."
            )
            interpretation.append("")

        if dataflows_with_data:
            interpretation.append(
                "**Code HAS DATA in " + str(len(dataflows_with_data)) + " dataflow(s):**"
            )
            if not dimension_id:
                interpretation.extend([
                    "",
                    "**Note:** To verify which codelist each dimension uses, call "
                    "get_dataflow_structure() for the matched dataflows.",
                ])
            if len(dataflows_with_data) >= 2:
                interpretation.extend([
                    "",
                    "**Tip:** To check how these dataflows can be joined, use "
                    "compare_dataflow_dimensions(df_a, df_b) — it shows shared "
                    "dimensions, code overlap, and recommended join columns.",
                ])
        else:
            no_data_msg = "**Code '" + code + "' has NO DATA in any of the "
            no_data_msg += str(constraints_searched) + " dataflows"
            if dimension_id:
                no_data_msg += " (dimension: " + dimension_id + ")"
            no_data_msg += "**"
            interpretation.append(no_data_msg)

        return CrossDataflowCodeUsageResult(
            dimension_id=dimension_id,
            code=code,
            total_dataflows_checked=constraints_searched,
            dataflows_with_data=dataflows_with_data,
            summary=summary,
            interpretation=interpretation,
            api_calls_made=api_calls,
        )

    except Exception as e:
        logger.exception("Failed to find code usage across dataflows")
        return CrossDataflowCodeUsageResult(
            dimension_id=dimension_id,
            code=code,
            total_dataflows_checked=0,
            dataflows_with_data=[],
            summary={
                "dataflows_checked": 0,
                "with_data": 0,
                "without_data": 0,
            },
            interpretation=["Error: " + str(e)],
            api_calls_made=api_calls,
        )


# =============================================================================
# Cross-Dataflow Dimension Comparison
# =============================================================================


class _ConstraintInfo:
    """Parsed constraint data: used codes and time range."""

    __slots__ = ("used_codes", "time_start", "time_end", "constraint_type", "constraint_id")

    def __init__(self) -> None:
        self.used_codes: dict[str, set[str]] = {}
        self.time_start: str | None = None
        self.time_end: str | None = None
        self.constraint_type: str | None = None  # "Actual" or "Allowed"
        self.constraint_id: str | None = None


def _parse_constraint_xml(
    root: Any,
    ns: dict[str, str],
    info: _ConstraintInfo,
) -> bool:
    """
    Parse ContentConstraint from an XML root into a _ConstraintInfo.

    Prefers Actual constraints, falls back to Allowed.
    Populates info.used_codes, info.time_start, info.time_end, info.constraint_type.

    Returns True if a constraint was found, False otherwise.
    """
    from datetime import date as date_type

    # Find constraint: prefer Actual, fall back to Allowed
    chosen_constraint = None
    allowed_fallback = None
    for constraint in root.findall(".//str:ContentConstraint", ns):
        ctype = constraint.get("type", "")
        if ctype == "Actual":
            chosen_constraint = constraint
            break
        if ctype == "Allowed" and allowed_fallback is None:
            allowed_fallback = constraint

    if chosen_constraint is None:
        chosen_constraint = allowed_fallback

    if chosen_constraint is None:
        return False

    info.constraint_type = chosen_constraint.get("type", "")
    info.constraint_id = chosen_constraint.get("id", "")

    # Extract used codes per dimension
    for cube_region in chosen_constraint.findall(".//str:CubeRegion", ns):
        if cube_region.get("include", "true") != "true":
            continue
        for key_value in cube_region.findall(".//com:KeyValue", ns):
            dim_id = key_value.get("id", "")
            for value in key_value.findall("./com:Value", ns):
                if value.text:
                    if dim_id not in info.used_codes:
                        info.used_codes[dim_id] = set()
                    info.used_codes[dim_id].add(value.text)

    # Extract time range (earliest start / latest end across CubeRegions)
    time_start: date_type | None = None
    time_end: date_type | None = None

    for cube_region in chosen_constraint.findall(".//str:CubeRegion", ns):
        if cube_region.get("include", "true") != "true":
            continue
        for time_range in cube_region.findall(".//com:TimeRange", ns):
            for start_el in time_range.findall("com:StartPeriod", ns):
                try:
                    val = date_type.fromisoformat(start_el.text[:10])
                    if time_start is None or val < time_start:
                        time_start = val
                except (ValueError, TypeError):
                    pass
            for end_el in time_range.findall("com:EndPeriod", ns):
                try:
                    val = date_type.fromisoformat(end_el.text[:10])
                    if time_end is None or val > time_end:
                        time_end = val
                except (ValueError, TypeError):
                    pass

    if time_start is not None:
        info.time_start = time_start.isoformat()
    if time_end is not None:
        info.time_end = time_end.isoformat()

    return True


async def _fetch_constraint_info(
    client: SDMXProgressiveClient,
    dataflow_id: str,
    agency: str,
    endpoint_key: str | None = None,
) -> tuple[_ConstraintInfo, int]:
    """
    Fetch used codes and time range from constraints using the config strategy.

    Looks up the ``single_flow`` constraint strategy for the endpoint and
    executes the appropriate query.  When *endpoint_key* is ``None`` (custom
    endpoint), falls back to a two-step cascade:
      1. /availableconstraint/{flow}/all/all/all
      2. ?references=contentconstraint

    Returns (_ConstraintInfo, api_calls_made).
    Returns (empty info, api_calls) when no constraint is found or on error.
    """
    import xml.etree.ElementTree as ET

    from config import get_constraint_strategy
    from utils import SDMX_NAMESPACES

    ns = SDMX_NAMESPACES
    info = _ConstraintInfo()
    api_calls = 0
    headers = {"Accept": "application/vnd.sdmx.structure+xml;version=2.1"}

    strategy = get_constraint_strategy(endpoint_key, "single_flow") if endpoint_key else None

    try:
        session = await client._get_session()

        if strategy == "availableconstraint":
            url = (
                client.base_url + "/availableconstraint/"
                + dataflow_id + "/all/all/all"
            )
            resp = await session.get(url, headers=headers, timeout=120)
            api_calls += 1
            if resp.status_code == 200 and len(resp.content) > 0:
                root = ET.fromstring(resp.content)
                _parse_constraint_xml(root, ns, info)
            return info, api_calls

        elif strategy == "references":
            url = (
                client.base_url + "/dataflow/" + agency + "/"
                + dataflow_id + "/latest?references=contentconstraint"
            )
            resp = await session.get(url, headers=headers, timeout=120)
            api_calls += 1
            if resp.status_code == 200 and len(resp.content) > 0:
                root = ET.fromstring(resp.content)
                _parse_constraint_xml(root, ns, info)
            return info, api_calls

        elif strategy == "references_all":
            # ILO: /availableconstraint/ returns 500, but ?references=all
            # on the dataflow endpoint includes Actual constraints with
            # full dimension coverage.
            url = (
                client.base_url + "/dataflow/" + agency + "/"
                + dataflow_id + "/latest?references=all"
            )
            resp = await session.get(url, headers=headers, timeout=120)
            api_calls += 1
            if resp.status_code == 200 and len(resp.content) > 0:
                root = ET.fromstring(resp.content)
                _parse_constraint_xml(root, ns, info)
            return info, api_calls

        elif strategy is None and endpoint_key is not None:
            # Known endpoint with no constraint support — don't waste API calls
            return info, api_calls

        else:
            # Unknown/custom endpoint — cascade: try availableconstraint first,
            # then references as fallback
            avail_url = (
                client.base_url + "/availableconstraint/"
                + dataflow_id + "/all/all/all"
            )
            try:
                resp = await session.get(avail_url, headers=headers, timeout=120)
                api_calls += 1
                if resp.status_code == 200 and len(resp.content) > 0:
                    root = ET.fromstring(resp.content)
                    if _parse_constraint_xml(root, ns, info):
                        return info, api_calls
            except Exception:
                api_calls += 1

            ref_url = (
                client.base_url + "/dataflow/" + agency + "/"
                + dataflow_id + "/latest?references=contentconstraint"
            )
            resp = await session.get(ref_url, headers=headers, timeout=120)
            api_calls += 1
            if resp.status_code == 200 and len(resp.content) > 0:
                root = ET.fromstring(resp.content)
                _parse_constraint_xml(root, ns, info)

            return info, api_calls

    except Exception as e:
        logger.warning(
            "Failed to fetch constraint info for %s: %s", dataflow_id, e
        )
        return info, max(api_calls, 1)


@mcp.tool(annotations=_READ_ONLY_QUERY)
async def compare_dataflow_dimensions(
    dataflow_id_a: str,
    dataflow_id_b: str,
    endpoint_a: str | None = None,
    endpoint_b: str | None = None,
    ctx: Context[Any, Any] | None = None,
) -> DataflowDimensionComparisonResult:
    """
    Compare two dataflows, from one provider or two, before combining their data.

    Args:
        dataflow_id_a, dataflow_id_b: The dataflows
        endpoint_a, endpoint_b: Their provider keys; default: the server's

    Returns:
        Shared dimensions, code and time overlap, and suggested join columns
    """
    # Default endpoint for error-branch display when endpoint_a/b aren't provided
    app_ctx = get_app_context(ctx)
    default_ep = (
        app_ctx.state.default_endpoint_key if app_ctx is not None else "SPC"
    )
    api_calls = 0
    try:
        client_a, ep_key_a = await _resolve_client(ctx, endpoint_a)
        client_b, ep_key_b = await _resolve_client(ctx, endpoint_b)

        agency_a = client_a.agency_id
        agency_b = client_b.agency_id

        if ctx:
            msg = "Comparing " + dataflow_id_a + " (" + ep_key_a + ")"
            msg += " vs " + dataflow_id_b + " (" + ep_key_b + ")..."
            await ctx.info(msg)

        # Fetch structures (get_structure_summary calls get_dataflow_overview + DSD fetch)
        structure_a = await client_a.get_structure_summary(
            dataflow_id_a, agency_id=agency_a, ctx=ctx
        )
        api_calls += 1

        structure_b = await client_b.get_structure_summary(
            dataflow_id_b, agency_id=agency_b, ctx=ctx
        )
        api_calls += 1

        # Fetch constraint info (used codes + time ranges) — 1 API call each
        constraint_a, calls_a = await _fetch_constraint_info(
            client_a, dataflow_id_a, agency_a, endpoint_key=ep_key_a
        )
        api_calls += calls_a

        constraint_b, calls_b = await _fetch_constraint_info(
            client_b, dataflow_id_b, agency_b, endpoint_key=ep_key_b
        )
        api_calls += calls_b

        used_codes_a = constraint_a.used_codes
        used_codes_b = constraint_b.used_codes
        has_constraints = bool(used_codes_a) or bool(used_codes_b)

        # Try to get dataflow names (non-fatal)
        name_a = ""
        name_b = ""
        try:
            overview_a = await client_a.get_dataflow_overview(
                dataflow_id_a, agency_id=agency_a, ctx=ctx
            )
            name_a = overview_a.name
        except Exception:
            pass
        try:
            overview_b = await client_b.get_dataflow_overview(
                dataflow_id_b, agency_id=agency_b, ctx=ctx
            )
            name_b = overview_b.name
        except Exception:
            pass

        # Build dimension maps (exclude TimeDimension)
        dims_a = {
            d.id: d for d in structure_a.dimensions if d.type != "TimeDimension"
        }
        dims_b = {
            d.id: d for d in structure_b.dimensions if d.type != "TimeDimension"
        }

        all_dim_ids = sorted(set(dims_a.keys()) | set(dims_b.keys()))

        # Classify dimensions and compute used-code overlap
        dimensions: list[DimensionComparison] = []
        shared_dims: list[str] = []
        compatible_dims: list[str] = []
        join_columns: list[str] = []

        for dim_id in all_dim_ids:
            da = dims_a.get(dim_id)
            db = dims_b.get(dim_id)

            if da is not None and db is not None:
                # Dimension exists in both — classify by codelist
                cl_ref_a = da.codelist_ref
                cl_ref_b = db.codelist_ref

                cl_id_a = cl_ref_a["id"] if cl_ref_a else None
                cl_id_b = cl_ref_b["id"] if cl_ref_b else None
                cl_agency_a = cl_ref_a.get("agency", agency_a) if cl_ref_a else agency_a
                cl_agency_b = cl_ref_b.get("agency", agency_b) if cl_ref_b else agency_b
                cl_ver_a = cl_ref_a.get("version") if cl_ref_a else None
                cl_ver_b = cl_ref_b.get("version") if cl_ref_b else None

                same_cl_id = cl_id_a == cl_id_b and cl_agency_a == cl_agency_b

                # Compute overlap from actually-used codes
                codes_a_set = used_codes_a.get(dim_id, set())
                codes_b_set = used_codes_b.get(dim_id, set())
                overlap = None

                if codes_a_set or codes_b_set:
                    shared_codes = codes_a_set & codes_b_set
                    only_a_codes = codes_a_set - codes_b_set
                    only_b_codes = codes_b_set - codes_a_set
                    max_used = max(len(codes_a_set), len(codes_b_set))
                    pct = (len(shared_codes) / max_used * 100) if max_used > 0 else 0.0

                    overlap = CodeOverlap(
                        codelist_a=cl_id_a or "",
                        codelist_b=cl_id_b or "",
                        version_a=cl_ver_a,
                        version_b=cl_ver_b,
                        same_codelist=same_cl_id,
                        used_in_a=len(codes_a_set),
                        used_in_b=len(codes_b_set),
                        used_in_both=len(shared_codes),
                        only_in_a=len(only_a_codes),
                        only_in_b=len(only_b_codes),
                        overlap_pct=round(pct, 1),
                        sample_shared_codes=sorted(shared_codes)[:10],
                        sample_only_in_a=sorted(only_a_codes)[:5],
                        sample_only_in_b=sorted(only_b_codes)[:5],
                    )

                if same_cl_id:
                    # Same codelist ID+agency → "shared"
                    dimensions.append(DimensionComparison(
                        dimension_id=dim_id,
                        status="shared",
                        position_a=da.position,
                        position_b=db.position,
                        codelist_a=cl_id_a,
                        codelist_b=cl_id_b,
                        codelist_version_a=cl_ver_a,
                        codelist_version_b=cl_ver_b,
                        code_overlap=overlap,
                    ))
                    shared_dims.append(dim_id)
                    # Join column if identical version, or high overlap of used codes
                    if cl_ver_a == cl_ver_b:
                        join_columns.append(dim_id)
                    elif overlap is not None and overlap.overlap_pct >= 50:
                        join_columns.append(dim_id)

                else:
                    # Different codelist → "compatible"
                    dimensions.append(DimensionComparison(
                        dimension_id=dim_id,
                        status="compatible",
                        position_a=da.position,
                        position_b=db.position,
                        codelist_a=cl_id_a,
                        codelist_b=cl_id_b,
                        codelist_version_a=cl_ver_a,
                        codelist_version_b=cl_ver_b,
                        code_overlap=overlap,
                    ))
                    compatible_dims.append(dim_id)
                    if overlap is not None and overlap.overlap_pct >= 50:
                        join_columns.append(dim_id)

            elif da is not None:
                # Only in A
                cl_ref_a = da.codelist_ref
                dimensions.append(DimensionComparison(
                    dimension_id=dim_id,
                    status="unique_to_a",
                    position_a=da.position,
                    codelist_a=cl_ref_a["id"] if cl_ref_a else None,
                    codelist_version_a=cl_ref_a.get("version") if cl_ref_a else None,
                ))

            else:
                # Only in B
                cl_ref_b = db.codelist_ref  # type: ignore[union-attr]
                dimensions.append(DimensionComparison(
                    dimension_id=dim_id,
                    status="unique_to_b",
                    position_b=db.position,  # type: ignore[union-attr]
                    codelist_b=cl_ref_b["id"] if cl_ref_b else None,
                    codelist_version_b=cl_ref_b.get("version") if cl_ref_b else None,
                ))

        # Check for shared TimeDimension — always a join key for time series
        time_dims_a = {d.id for d in structure_a.dimensions if d.type == "TimeDimension"}
        time_dims_b = {d.id for d in structure_b.dimensions if d.type == "TimeDimension"}
        shared_time_dims = time_dims_a & time_dims_b
        if shared_time_dims:
            for td in sorted(shared_time_dims):
                join_columns.append(td)

        # Build interpretation
        interpretation: list[str] = []
        interpretation.append(
            "**Comparing** " + dataflow_id_a + " (" + ep_key_a + ")"
            + " vs " + dataflow_id_b + " (" + ep_key_b + ")"
        )
        if name_a:
            interpretation.append("  A: " + name_a)
        if name_b:
            interpretation.append("  B: " + name_b)
        interpretation.append("")

        total = len(dimensions)
        interpretation.append(
            "**Dimensions:** " + str(total) + " total, "
            + str(len(shared_dims)) + " shared, "
            + str(len(compatible_dims)) + " compatible, "
            + str(total - len(shared_dims) - len(compatible_dims)) + " unique"
        )

        if shared_dims:
            interpretation.append("**Shared:** " + ", ".join(shared_dims))
        if compatible_dims:
            interpretation.append("**Compatible:** " + ", ".join(compatible_dims))

        unique_a = [d.dimension_id for d in dimensions if d.status == "unique_to_a"]
        unique_b = [d.dimension_id for d in dimensions if d.status == "unique_to_b"]
        if unique_a:
            interpretation.append("**Only in A:** " + ", ".join(unique_a))
        if unique_b:
            interpretation.append("**Only in B:** " + ", ".join(unique_b))

        # Note constraint types used
        ct_a = constraint_a.constraint_type
        ct_b = constraint_b.constraint_type
        if not has_constraints:
            interpretation.append(
                "**Note:** No ContentConstraint found for either dataflow. "
                "Code overlap could not be computed."
            )
        else:
            constraint_notes: list[str] = []
            if ct_a == "Allowed":
                constraint_notes.append("A uses Allowed constraint (permitted codes, not confirmed)")
            if ct_b == "Allowed":
                constraint_notes.append("B uses Allowed constraint (permitted codes, not confirmed)")
            if not ct_a and used_codes_b:
                constraint_notes.append("A has no constraint (code overlap is one-sided)")
            if not ct_b and used_codes_a:
                constraint_notes.append("B has no constraint (code overlap is one-sided)")
            if constraint_notes:
                interpretation.append(
                    "**Constraint info:** " + "; ".join(constraint_notes)
                )

        # Report overlap details for shared/compatible dims
        for dim in dimensions:
            if dim.code_overlap is not None:
                ol = dim.code_overlap
                interpretation.append(
                    "**" + dim.dimension_id + " used-code overlap:** "
                    + str(ol.used_in_both) + "/"
                    + str(max(ol.used_in_a, ol.used_in_b))
                    + " (" + str(ol.overlap_pct) + "%)"
                )

        # Compute time overlap
        time_overlap = None
        if constraint_a.time_start and constraint_a.time_end and \
                constraint_b.time_start and constraint_b.time_end:
            from datetime import date as date_type

            t_start_a = date_type.fromisoformat(constraint_a.time_start)
            t_end_a = date_type.fromisoformat(constraint_a.time_end)
            t_start_b = date_type.fromisoformat(constraint_b.time_start)
            t_end_b = date_type.fromisoformat(constraint_b.time_end)

            ol_start = max(t_start_a, t_start_b)
            ol_end = min(t_end_a, t_end_b)
            has_time_overlap = ol_start <= ol_end

            overlap_years = 0.0
            if has_time_overlap:
                overlap_years = round((ol_end - ol_start).days / 365.25, 1)

            time_overlap = TimeOverlap(
                range_a=TimeRange(
                    start=constraint_a.time_start,
                    end=constraint_a.time_end,
                ),
                range_b=TimeRange(
                    start=constraint_b.time_start,
                    end=constraint_b.time_end,
                ),
                overlap_start=ol_start.isoformat() if has_time_overlap else None,
                overlap_end=ol_end.isoformat() if has_time_overlap else None,
                has_overlap=has_time_overlap,
                overlap_years=overlap_years,
            )

            interpretation.append("")
            interpretation.append(
                "**Time range A:** " + constraint_a.time_start
                + " to " + constraint_a.time_end
            )
            interpretation.append(
                "**Time range B:** " + constraint_b.time_start
                + " to " + constraint_b.time_end
            )
            if has_time_overlap:
                interpretation.append(
                    "**Time overlap:** " + ol_start.isoformat()
                    + " to " + ol_end.isoformat()
                    + " (~" + str(overlap_years) + " years)"
                )
            else:
                interpretation.append("**Time overlap:** none")

        if join_columns:
            interpretation.append("")
            interpretation.append("**Recommended join columns:** " + ", ".join(join_columns))

        # Next steps
        next_steps: list[str] = []
        if join_columns:
            next_steps.append(
                "Use " + ", ".join(join_columns) + " as join keys when combining data"
            )
        if time_overlap is not None and time_overlap.has_overlap:
            next_steps.append(
                "Filter both queries to the overlapping period: "
                + (time_overlap.overlap_start or "") + " to "
                + (time_overlap.overlap_end or "")
            )
        if compatible_dims:
            next_steps.append(
                "Review compatible dimensions ("
                + ", ".join(compatible_dims)
                + ") for code mapping needs"
            )
        if unique_a or unique_b:
            next_steps.append(
                "Unique dimensions will need to be handled as extra columns or filters"
            )
        next_steps.append("Use build_data_url() to fetch data from each dataflow")

        _register_dataflow_if_possible(ctx, ep_key_a, dataflow_id_a)
        _register_dataflow_if_possible(ctx, ep_key_b, dataflow_id_b)

        return DataflowDimensionComparisonResult(
            dataflow_a=dataflow_id_a,
            dataflow_b=dataflow_id_b,
            endpoint_a=ep_key_a,
            endpoint_b=ep_key_b,
            dataflow_name_a=name_a,
            dataflow_name_b=name_b,
            dimensions=dimensions,
            shared_dimensions=shared_dims,
            compatible_dimensions=compatible_dims,
            join_columns=join_columns,
            time_overlap=time_overlap,
            interpretation=interpretation,
            api_calls_made=api_calls,
            next_steps=next_steps,
        )

    except ValueError as e:
        # Invalid endpoint key
        interp = ["Error: " + str(e)]
        _extend_with_pair_hints(
            interp, ctx,
            endpoint_a or default_ep, dataflow_id_a,
            endpoint_b or default_ep, dataflow_id_b,
            str(e),
        )
        return DataflowDimensionComparisonResult(
            dataflow_a=dataflow_id_a,
            dataflow_b=dataflow_id_b,
            endpoint_a=endpoint_a or default_ep,
            endpoint_b=endpoint_b or default_ep,
            dimensions=[],
            interpretation=interp,
        )

    except Exception as e:
        logger.exception("Failed to compare dataflow dimensions")
        interp = ["Error: " + str(e)]
        _extend_with_pair_hints(
            interp, ctx,
            endpoint_a or default_ep, dataflow_id_a,
            endpoint_b or default_ep, dataflow_id_b,
            str(e),
        )
        return DataflowDimensionComparisonResult(
            dataflow_a=dataflow_id_a,
            dataflow_b=dataflow_id_b,
            endpoint_a=endpoint_a or default_ep,
            endpoint_b=endpoint_b or default_ep,
            dimensions=[],
            interpretation=interp,
            api_calls_made=api_calls,
        )


@mcp.tool(annotations=_READ_ONLY_QUERY)
async def get_data_availability(
    dataflow_id: str,
    filters: dict[str, str] | None = None,
    agency_id: str | None = None,
    endpoint: str | None = None,
    ctx: Context[Any, Any] | None = None,
) -> DataAvailabilityResult:
    """
    Get the codes and time range that have data, for a dataflow or a selection.

    For a whole dataflow, get_dataflow_structure(include_availability=True)
    gives the same with the structure.

    Args:
        dataflow_id: The dataflow
        filters: Dimension id -> code, to narrow the selection
        agency_id: Owning agency as given by list_dataflows
        endpoint: Provider key for this call; default: the server's

    Returns:
        Codes with data by dimension, time range and observation count
    """
    from tools.sdmx_tools import get_data_availability as get_availability_impl

    client, ep_key = await _resolve_client(ctx, endpoint)
    agency_id = agency_id or client.agency_id

    result = await get_availability_impl(
        client=client,
        dataflow_id=dataflow_id,
        filters=filters,
        agency_id=agency_id,
        ctx=ctx,
    )

    # Build time range if present
    time_range = None
    if result.get("time_range"):
        tr = result["time_range"]
        time_range = TimeRange(start=tr.get("start"), end=tr.get("end"))

    interpretation = list(result.get("interpretation", []))
    if "error" in result:
        interpretation.insert(0, "Error: " + str(result["error"]))
        hint = _maybe_mismatch_hint(ctx, ep_key, dataflow_id, str(result["error"]))
        if hint:
            interpretation.append(hint)
    else:
        _register_dataflow_if_possible(ctx, ep_key, dataflow_id)

    return DataAvailabilityResult(
        discovery_level=result.get("discovery_level", "availability"),
        dataflow_id=result.get("dataflow_id", dataflow_id),
        has_constraint=result.get("has_constraint", False),
        constraint_id=result.get("constraint_id"),
        constraint_type=result.get("constraint_type"),
        note=result.get("note"),
        time_range=time_range,
        cube_regions=result.get("cube_regions", []),
        interpretation=interpretation,
        dimension_values_checked=result.get("dimension_values_checked"),
        data_exists=result.get("data_exists"),
        observation_count=result.get("observation_count"),
        recommendation=result.get("recommendation"),
    )


@mcp.tool(annotations=_READ_ONLY_QUERY)
async def validate_query(
    dataflow_id: str,
    key: str | None = None,
    filters: dict[str, str] | None = None,
    start_period: str | None = None,
    end_period: str | None = None,
    agency_id: str | None = None,
    endpoint: str | None = None,
    ctx: Context[Any, Any] | None = None,
) -> ValidationResult:
    """
    Check a query's syntax and codes without running it.

    probe_data_url also tells whether the query returns data.

    Args:
        dataflow_id: The dataflow
        key: Dimension codes separated by dots, or use filters
        filters: Dimension id -> code
        start_period, end_period: Time range
        agency_id: Owning agency as given by list_dataflows
        endpoint: Provider key for this call; default: the server's

    Returns:
        Errors, warnings and the validated parameters
    """
    from tools.sdmx_tools import validate_query as validate_impl

    client, ep_key = await _resolve_client(ctx, endpoint)
    agency_id = agency_id or client.agency_id

    result = await validate_impl(
        client=client,
        dataflow_id=dataflow_id,
        key=key,
        filters=filters,
        start_period=start_period,
        end_period=end_period,
        agency_id=agency_id,
        ctx=ctx,
    )

    is_valid = result.get("is_valid", False)
    errors = result.get("errors", [])
    suggestion = None
    if is_valid:
        _register_dataflow_if_possible(ctx, ep_key, dataflow_id)
    else:
        # Concatenate error text so _maybe_mismatch_hint can detect
        # not-found signatures inside the validation errors.
        error_text = " ".join(str(e) for e in errors)
        suggestion = _maybe_mismatch_hint(ctx, ep_key, dataflow_id, error_text)

    return ValidationResult(
        valid=is_valid,
        dataflow_id=dataflow_id,
        key=key or "",
        errors=errors,
        warnings=result.get("warnings", []),
        invalid_codes=[],
        suggestion=suggestion,
    )


@mcp.tool(annotations=_READ_ONLY_QUERY)
async def build_key(
    dataflow_id: str,
    filters: dict[str, str] | None = None,
    agency_id: str | None = None,
    endpoint: str | None = None,
    ctx: Context[Any, Any] | None = None,
) -> KeyBuildResult:
    """
    Build the dot-separated SDMx key for a set of filters.

    build_data_url and probe_data_url do this themselves.

    Args:
        dataflow_id: The dataflow
        filters: Dimension id -> code; dimensions left out mean all values
        agency_id: Owning agency as given by list_dataflows
        endpoint: Provider key for this call; default: the server's

    Returns:
        The key
    """
    from tools.sdmx_tools import build_sdmx_key

    client, ep_key = await _resolve_client(ctx, endpoint)
    agency_id = agency_id or client.agency_id

    result = await build_sdmx_key(client, dataflow_id, filters or {}, agency_id, ctx)

    if "error" in result:
        usage = f"Error: {result['error']}"
        hint = _maybe_mismatch_hint(ctx, ep_key, dataflow_id, result["error"])
        if hint:
            usage = usage + "\n" + hint
        return KeyBuildResult(
            dataflow_id=dataflow_id,
            version="latest",
            key="",
            dimensions_used=filters or {},
            dimensions_wildcard=[],
            key_template="",
            usage=usage,
        )

    _register_dataflow_if_possible(ctx, ep_key, dataflow_id)

    return KeyBuildResult(
        dataflow_id=result.get("dataflow_id", dataflow_id),
        version="latest",
        key=result.get("key", ""),
        dimensions_used=result.get("filters_applied", {}),
        dimensions_wildcard=[],
        key_template="",
        usage=result.get("usage", "Use this key in build_data_url()"),
    )


@mcp.tool(annotations=_READ_ONLY_QUERY)
async def build_data_url(
    dataflow_id: str,
    key: str | None = None,
    filters: dict[str, str] | None = None,
    start_period: str | None = None,
    end_period: str | None = None,
    format_type: str = "csv",
    agency_id: str | None = None,
    endpoint: str | None = None,
    ctx: Context[Any, Any] | None = None,
) -> DataUrlResult:
    """
    Build the URL that downloads a query's data, without checking for data.

    probe_data_url returns the same URL and checks it.

    Args:
        dataflow_id: The dataflow
        key: Dimension codes separated by dots, or use filters
        filters: Dimension id -> code; join several codes with "+"
        start_period, end_period: Time range
        format_type: csv, json or xml
        agency_id: Owning agency; corrected when missing or wrong
        endpoint: Provider key for this call; default: the server's

    Returns:
        `url`
    """
    from tools.sdmx_tools import build_data_url as build_url_impl

    client, ep_key = await _resolve_client(ctx, endpoint)
    agency_id, dataflow_id = _owner_and_flow(dataflow_id, agency_id)
    agency_id = agency_id or client.agency_id

    result = await build_url_impl(
        client=client,
        dataflow_id=dataflow_id,
        key=key,
        filters=filters,
        start_period=start_period,
        end_period=end_period,
        agency_id=agency_id,
        output_format=format_type,
        include_headers=True,
        ctx=ctx,
    )

    if "error" in result:
        usage = f"Error: {result['error']}"
        hint = _maybe_mismatch_hint(ctx, ep_key, dataflow_id, result["error"])
        if hint:
            usage = usage + "\n" + hint
        return DataUrlResult(
            dataflow_id=dataflow_id,
            version="latest",
            key=key or "",
            format=format_type,
            url="",
            dimension_at_observation="AllDimensions",
            time_range=None,
            usage=usage,
            formats_available=["csv", "json", "xml"],
            note=result.get("hint"),
        )

    # Build time range
    time_range = None
    if result.get("start_period") or result.get("end_period"):
        time_range = TimeRange(start=result.get("start_period"), end=result.get("end_period"))

    _register_dataflow_if_possible(ctx, ep_key, dataflow_id)

    return DataUrlResult(
        dataflow_id=dataflow_id,
        version="latest",
        key=result.get("key", ""),
        format=format_type,
        url=result.get("url", ""),
        dimension_at_observation="AllDimensions",
        time_range=time_range,
        usage=result.get("usage", "Use this URL to retrieve the actual statistical data"),
        formats_available=["csv", "json", "xml"],
        note=None,
    )


@mcp.tool(annotations=_READ_ONLY_QUERY)
async def probe_data_url(
    data_url: str | None = None,
    dataflow_id: str | None = None,
    filters: dict[str, str] | None = None,
    start_period: str | None = None,
    end_period: str | None = None,
    agency_id: str | None = None,
    sample_observations_limit: int = 5,
    max_distinct_values_per_dimension: int = 10,
    timeout_ms: int = 30000,
    endpoint: str | None = None,
    ctx: Context[Any, Any] | None = None,
) -> ProbeResult:
    """
    Check that a query returns data, and get its data URL.

    Use it to locate data or to prepare a chart or download. It shows the shape
    of the data and the latest observation of a few series.
    For figures to report, use get_observations.

    Args:
        dataflow_id: The dataflow, with filters; or give data_url instead
        filters: Dimension id -> code; join several codes with "+"; dimensions
            left out mean all values
        start_period, end_period: Time range
        agency_id: Owning agency, unless dataflow_id has it ("AGENCY,ID")
        data_url: A complete SDMx data URL to check
        sample_observations_limit, max_distinct_values_per_dimension: Sample size
        timeout_ms: Time limit; the default suits slow providers
        endpoint: Provider key for this call; default: the server's

    Returns:
        status (nonempty, empty or error), counts, dimensions, units and `data_url`
    """
    from tools.probing_tools import probe_data_url as probe_impl

    client, ep_key = await _resolve_client(ctx, endpoint)

    if dataflow_id is not None:
        agency_id, dataflow_id = _owner_and_flow(dataflow_id, agency_id)
    if data_url is None and dataflow_id is not None:
        # Same builder as the build_data_url tool, so the URL probed is the URL
        # a client goes on to fetch.
        built = await build_data_url(
            dataflow_id=dataflow_id,
            filters=filters,
            start_period=start_period,
            end_period=end_period,
            agency_id=agency_id,
            endpoint=endpoint,
            ctx=ctx,
        )
        if not built.url:
            return ProbeResult(status="error", notes=[built.usage])
        data_url = built.url

    if data_url is not None:
        refusal = _data_url_refusal(data_url, client, ep_key)
        if refusal:
            return ProbeResult(status="error", notes=[refusal])

    # The probe cache is process-wide: MCP 2026-07-28 has no sessions and
    # probes only read public statistics, so a cached result is valid for
    # every caller.
    probe_cache = None
    probe_cache_lock = None
    app_ctx = get_app_context(ctx)
    if app_ctx is not None:
        probe_cache = app_ctx.state.probe_cache
        probe_cache_lock = app_ctx.state.lock

    result = await probe_impl(
        client=client,
        data_url=data_url,
        dataflow_id=dataflow_id,
        filters=filters,
        start_period=start_period,
        end_period=end_period,
        agency_id=agency_id,
        sample_limit=sample_observations_limit,
        max_distinct_per_dim=max_distinct_values_per_dimension,
        timeout_ms=timeout_ms,
        probe_cache=probe_cache,
        probe_cache_lock=probe_cache_lock,
    )

    dim_summaries: dict[str, DimensionSummary] = {}
    for dim_id, summary in result.get("dimensions", {}).items():
        dim_summaries[dim_id] = DimensionSummary(
            distinct_count=summary.get("distinct_count", 0),
            sample_values=summary.get("sample_values", []),
        )

    sample_obs = [
        SampleObservation(
            dimensions=obs.get("dimensions", {}),
            value=obs.get("value"),
        )
        for obs in result.get("sample_observations", [])
    ]

    status = result.get("status", "error")
    notes = list(result.get("notes", []))
    attributes = result.get("attributes", {})
    unit_mult = attributes.get("UNIT_MULT", [])
    if len(unit_mult) == 1 and unit_mult[0] not in ("0", ""):
        notes.append(
            "Values are scaled: UNIT_MULT=" + unit_mult[0] + " means each value is in units of 10^"
            + unit_mult[0] + "; multiply by that for the full amount."
        )
    elif len(unit_mult) > 1:
        notes.append(
            "UNIT_MULT differs across the probed rows (" + ", ".join(unit_mult)
            + "): values in this query are on different scales; filter so one scale remains."
        )
    if status == "nonempty":
        _register_dataflow_if_possible(ctx, ep_key, dataflow_id)
    else:
        # Notes carry probe diagnostics (HTTP status, timeout reason, etc.).
        # Feed the concatenated text so the helper's not-found heuristic can fire.
        note_text = " ".join(str(n) for n in notes)
        hint = _maybe_mismatch_hint(ctx, ep_key, dataflow_id, note_text)
        if hint:
            notes.append(hint)

    return ProbeResult(
        status=status,
        observation_count=result.get("observation_count", 0),
        series_count=result.get("series_count", 0),
        time_period_count=result.get("time_period_count", 0),
        dimensions=dim_summaries,
        attributes=attributes,
        has_time_dimension=result.get("has_time_dimension", False),
        geo_dimension_id=result.get("geo_dimension_id"),
        sample_observations=sample_obs,
        query_fingerprint=result.get("query_fingerprint", ""),
        data_url=data_url,
        notes=notes,
    )


@mcp.tool(annotations=_READ_ONLY_QUERY)
async def get_observations(
    dataflow_id: str,
    filters: dict[str, str],
    last_n: int | None = None,
    start_period: str | None = None,
    end_period: str | None = None,
    agency_id: str | None = None,
    max_observations: int = 100,
    endpoint: str | None = None,
    ctx: Context[Any, Any] | None = None,
) -> ObservationsResult:
    """
    Get figures with their period, unit and source. Use it for any value you report.

    One call covers several countries or indicators. In your answer, state each
    value's period and unit, and include `citation` with its link.

    Args:
        dataflow_id: The dataflow
        filters: Dimension id -> code or exact code name; join several with "+".
            Set every dimension you can: one left out returns all its values
        last_n: Latest N observations of each series (default 1 when no period
            is given)
        start_period, end_period: Time range, e.g. "2020", "2025-01"
        agency_id: Owning agency as given by list_dataflows
        max_observations: Row limit, at most 500
        endpoint: Provider key for this call; default: the server's

    Returns:
        `rows` under `columns`, `shared` values true of every row, `citation`,
        and `notes` with warnings to respect
    """
    from tools.observations import get_observations as observations_impl

    client, ep_key = await _resolve_client(ctx, endpoint)
    result = await observations_impl(
        client,
        dataflow_id,
        filters,
        last_n=last_n,
        start_period=start_period,
        end_period=end_period,
        agency_id=agency_id,
        max_observations=max_observations,
    )
    if result["status"] == "nonempty":
        _register_dataflow_if_possible(ctx, ep_key, dataflow_id)
    else:
        hint = _maybe_mismatch_hint(ctx, ep_key, dataflow_id, " ".join(result["notes"]))
        if hint:
            result["notes"].append(hint)
    return ObservationsResult(**result)


@mcp.tool(annotations=_READ_ONLY_QUERY)
async def suggest_nonempty_queries(
    data_url: str,
    relax_dimensions: list[str] | None = None,
    max_suggestions: int = 5,
    max_probes: int = 20,
    strategy: str = "least_change",
    intent_hint: str = "generic",
    endpoint: str | None = None,
    ctx: Context[Any, Any] | None = None,
) -> SuggestionResult:
    """
    Find nearby queries that do return data, when a probe came back empty.

    Args:
        data_url: The empty query
        relax_dimensions: Only relax these dimensions
        max_suggestions, max_probes: Limits
        strategy: least_change
        intent_hint: generic, kpi, timeseries, ranking or map
        endpoint: Provider key for this call; default: the server's

    Returns:
        Ranked `suggestions`, each with a `suggested_data_url`
    """
    from tools.probing_tools import suggest_nonempty_queries as suggest_impl

    client, ep_key = await _resolve_client(ctx, endpoint)

    refusal = _data_url_refusal(data_url, client, ep_key)
    if refusal:
        return SuggestionResult(original_status="error", notes=[refusal])

    result = await suggest_impl(
        client=client,
        data_url=data_url,
        relax_dimensions=relax_dimensions,
        max_suggestions=max_suggestions,
        max_probes=max_probes,
        intent_hint=intent_hint,
    )

    suggestions = [
        QuerySuggestion(
            rank=s["rank"],
            change_summary=s["change_summary"],
            changed_dimensions=s["changed_dimensions"],
            suggested_data_url=s["suggested_data_url"],
            probe_result=SuggestionProbeResult(
                status=s["probe_result"]["status"],
                observation_count=s["probe_result"]["observation_count"],
                series_count=s["probe_result"]["series_count"],
                time_period_count=s["probe_result"]["time_period_count"],
            ),
        )
        for s in result.get("suggestions", [])
    ]

    return SuggestionResult(
        original_status=result.get("original_status", "error"),
        original_query_fingerprint=result.get("original_query_fingerprint", ""),
        suggestions=suggestions,
        probes_used=result.get("probes_used", 0),
        notes=result.get("notes", []),
    )


# =============================================================================
# Reference Metadata Tools
# =============================================================================


@mcp.tool(annotations=_READ_ONLY_QUERY)
async def get_reference_metadata(
    dataflow_id: str,
    key: str | None = None,
    agency_id: str | None = None,
    endpoint: str | None = None,
    ctx: Context[Any, Any] | None = None,
) -> ReferenceMetadataResult:
    """
    Get a dataflow's reference metadata: source, methodology, licence, caveats.

    Args:
        dataflow_id: The dataflow
        key: Dimension key to narrow the request; advisable for large dataflows
        agency_id: Owning agency as given by list_dataflows
        endpoint: Provider key for this call; default: the server's

    Returns:
        Metadata attributes, and which channels the provider supports, so that
        "no metadata" and "cannot tell" stay distinct
    """
    from tools.reference_metadata import get_reference_metadata as get_reference_metadata_impl

    client, ep_key = await _resolve_client(ctx, endpoint)
    result = await get_reference_metadata_impl(
        client=client, dataflow_id=dataflow_id, key=key, agency_id=agency_id, ctx=ctx
    )

    # A channel that actually reached the provider (found/empty/too_broad --
    # too_broad still means a 200 came back) is evidence the dataflow is
    # real; register it for future mismatch hints. When every channel was
    # unsupported or inconclusive we have no such evidence either way, so
    # check instead whether this id is known on a different endpoint.
    channels = result.get("channels", {})
    confirmed = channels.get("msd_v2") in ("found", "empty", "too_broad") or channels.get(
        "dsd_attributes"
    ) in ("found", "empty", "too_broad")
    notes = list(result.get("notes", []))
    if confirmed:
        _register_dataflow_if_possible(ctx, ep_key, dataflow_id)
    else:
        hint = _maybe_mismatch_hint(ctx, ep_key, dataflow_id, "")
        if hint:
            notes.append(hint)

    attributes = [
        MetadataAttribute(**attr) for attr in result.get("metadata_attributes", [])
    ]
    coverage = (
        MetadataCoverage(**result["coverage"]) if result.get("coverage") is not None else None
    )

    return ReferenceMetadataResult(**{
        **result,
        "notes": notes,
        "metadata_attributes": attributes,
        "coverage": coverage,
    })


@mcp.tool(annotations=_READ_ONLY_QUERY)
async def get_metadata_attribute(
    dataflow_id: str,
    attribute_id: str,
    key: str | None = None,
    agency_id: str | None = None,
    endpoint: str | None = None,
    ctx: Context[Any, Any] | None = None,
) -> MetadataAttributeValuesResult:
    """
    Get every value of one metadata attribute, with the slice each applies to.

    Use it when get_reference_metadata reports drill_down=true.

    Args:
        dataflow_id: The dataflow
        attribute_id: An attribute id from get_reference_metadata
        key: Dimension key to narrow the request; advisable for large dataflows
        agency_id: Owning agency as given by list_dataflows
        endpoint: Provider key for this call; default: the server's

    Returns:
        The values, each with the dimension key it applies to
    """
    from tools.reference_metadata import get_metadata_attribute_values as get_values_impl

    client, ep_key = await _resolve_client(ctx, endpoint)
    result = await get_values_impl(
        client=client,
        dataflow_id=dataflow_id,
        attribute_id=attribute_id,
        key=key,
        agency_id=agency_id,
        ctx=ctx,
    )

    notes = list(result.get("notes", []))
    if "error" in result:
        # Retained for compatibility with consumers reading the "Error: "
        # prefix on notes[0]; the typed `status` field below is the
        # supported way to tell the four outcomes apart. Remove this once
        # consumers have moved to `status`.
        notes.insert(0, "Error: " + str(result["error"]))

    values = [MetadataValue(**v) for v in result.get("values", [])]

    return MetadataAttributeValuesResult(
        dataflow_id=result.get("dataflow_id", dataflow_id),
        attribute_id=result.get("attribute_id", attribute_id),
        label=result.get("label"),
        status=result["status"],
        value_kind=result.get("value_kind", "unknown"),
        values=values,
        total=result.get("total", 0),
        distinct_values=result.get("distinct_values", 0),
        truncated=result.get("truncated", False),
        notes=notes,
    )


# =============================================================================
# Structure Relationship Tools
# =============================================================================


def _generate_mermaid_diagram(
    target: StructureNode,
    nodes: list[StructureNode],
    edges: list[StructureEdge],
    show_versions: bool = False,
) -> str:
    """Generate a Mermaid diagram from nodes and edges.

    Args:
        target: The target structure node
        nodes: All nodes in the graph
        edges: All edges (relationships) in the graph
        show_versions: If True, display version numbers on each node
    """
    # Icon mapping for structure types
    icons = {
        "dataflow": "📊",
        "datastructure": "🏗️",
        "dsd": "🏗️",
        "codelist": "📋",
        "conceptscheme": "💡",
        "categoryscheme": "📁",
        "constraint": "🔒",
        "contentconstraint": "🔒",
        "categorisation": "🏷️",
        "agencyscheme": "🏛️",
        "dataproviderscheme": "🏢",
    }

    lines = ["graph TD"]

    # Group nodes by type for subgraphs
    node_groups: dict[str, list[StructureNode]] = {}
    for node in nodes:
        group_key = node.structure_type
        if group_key not in node_groups:
            node_groups[group_key] = []
        node_groups[group_key].append(node)

    # Subgraph labels
    subgraph_labels = {
        "dataflow": "Dataflows",
        "datastructure": "Data Structures",
        "dsd": "Data Structures",
        "codelist": "Codelists",
        "conceptscheme": "Concept Schemes",
        "categoryscheme": "Category Schemes",
        "constraint": "Constraints",
        "contentconstraint": "Constraints",
        "categorisation": "Categorisations",
    }

    # Generate subgraphs
    for group_type, group_nodes in node_groups.items():
        icon = icons.get(group_type, "📦")
        label = subgraph_labels.get(group_type, group_type.title())

        # Highlight target's group
        if target.structure_type == group_type:
            lines.append(f'    subgraph {group_type}["{label} ⭐"]')
        else:
            lines.append(f'    subgraph {group_type}["{label}"]')

        for node in group_nodes:
            # Escape special characters in names
            safe_name = node.name.replace('"', "'").replace("\n", " ")[:40]
            # Build version suffix if requested
            version_suffix = f" v{node.version}" if show_versions and node.version else ""
            if node.is_target:
                # Highlight target node
                lines.append(
                    f'        {node.node_id}["{icon} <b>{node.id}</b>{version_suffix}<br/>{safe_name}"]'
                )
            else:
                lines.append(
                    f'        {node.node_id}["{icon} {node.id}{version_suffix}<br/>{safe_name}"]'
                )

        lines.append("    end")

    # Generate edges
    for edge in edges:
        label = edge.label or edge.relationship
        lines.append(f'    {edge.source} -->|"{label}"| {edge.target}')

    # Add styling for target node
    lines.append(f"    style {target.node_id} fill:#e1f5fe,stroke:#01579b,stroke-width:3px")

    return "\n".join(lines)


@mcp.tool(annotations=_READ_ONLY_QUERY)
async def get_structure_diagram(
    structure_type: str,
    structure_id: str,
    agency_id: str | None = None,
    version: str = "latest",
    direction: str = "both",
    show_versions: bool = False,
    endpoint: str | None = None,
    ctx: Context[Any, Any] | None = None,
) -> StructureDiagramResult:
    """
    Draw a Mermaid diagram of a structure and what it is related to.

    Args:
        structure_type: dataflow, datastructure (dsd), codelist, conceptscheme
            or categoryscheme
        structure_id: Its id
        agency_id, version: Its owner and version
        direction: parents (what uses it), children (what it references) or
            both; ignored for a dataflow
        show_versions: Show version numbers
        endpoint: Provider key for this call; default: the server's

    Returns:
        `mermaid_diagram`, with its nodes, edges and an explanation
    """
    client, ep_key = await _resolve_client(ctx, endpoint)
    agency = agency_id or client.agency_id

    # ==========================================================================
    # DATAFLOW: Generate full SDMX hierarchy diagram
    # ==========================================================================
    if structure_type.lower() == "dataflow":
        return await _generate_dataflow_hierarchy_diagram(
            client, structure_id, agency, show_versions, ctx
        )

    # ==========================================================================
    # OTHER ARTIFACTS: Generate relationship diagram
    # ==========================================================================
    # ==========================================================================
    # DSD/DATASTRUCTURE: Generate component-focused diagram with parent dataflows
    # ==========================================================================
    if structure_type.lower() in ("dsd", "datastructure"):
        return await _generate_dsd_hierarchy_diagram(
            client, structure_id, agency, version, show_versions, ctx
        )

    if ctx:
        await ctx.info(f"Fetching {direction} references for {structure_type}/{structure_id}...")

    # Fetch structure references from client
    result = await client.get_structure_references(
        structure_type=structure_type,
        structure_id=structure_id,
        agency_id=agency,
        version=version,
        direction=direction,
        ctx=ctx,
    )

    if "error" in result:
        # Return error result
        error_node = StructureNode(
            node_id="error",
            structure_type=structure_type,
            id=structure_id,
            agency=agency,
            version=version,
            name=f"Error: {result['error']}",
            is_target=True,
        )
        interpretation = [f"Error: {result['error']}"]
        # Only hint when the structure is a dataflow — other structure types
        # (codelist, DSD, concept scheme) share id spaces with dataflows but
        # the mismatch hint would be misleading.
        if structure_type.lower() == "dataflow":
            hint = _maybe_mismatch_hint(ctx, ep_key, structure_id, str(result["error"]))
            if hint:
                interpretation.append(hint)
        return StructureDiagramResult(
            discovery_level="structure_relationships",
            target=error_node,
            direction=direction,
            depth=1,
            nodes=[error_node],
            edges=[],
            mermaid_diagram=f'graph TD\n    error["❌ Error: {result["error"]}"]',
            interpretation=interpretation,
            api_calls_made=1,
            note=result.get("details"),
        )

    # Build target node
    target_info = result.get("target", {})
    target_node = StructureNode(
        node_id=f"{structure_type}_{structure_id}".replace("-", "_").replace(".", "_"),
        structure_type=target_info.get("type", structure_type),
        id=target_info.get("id", structure_id),
        agency=target_info.get("agency", agency),
        version=target_info.get("version", version),
        name=target_info.get("name", structure_id),
        is_target=True,
    )

    # Build all nodes and edges
    nodes: list[StructureNode] = [target_node]
    edges: list[StructureEdge] = []
    interpretation: list[str] = []

    # Process parents
    parents = result.get("parents", [])
    if parents:
        interpretation.append(f"**{len(parents)} parent(s)** use this {structure_type}:")
        for parent in parents:
            node_id = f"{parent['type']}_{parent['id']}".replace("-", "_").replace(".", "_")
            parent_version = parent.get("version", "1.0")
            nodes.append(
                StructureNode(
                    node_id=node_id,
                    structure_type=parent["type"],
                    id=parent["id"],
                    agency=parent.get("agency", ""),
                    version=parent_version,
                    name=parent.get("name", parent["id"]),
                    is_target=False,
                )
            )
            edges.append(
                StructureEdge(
                    source=node_id,
                    target=target_node.node_id,
                    relationship=parent.get("relationship", "uses"),
                    label=parent.get("relationship", "uses"),
                )
            )
            # Include version in interpretation if show_versions is enabled
            version_info = f" v{parent_version}" if show_versions else ""
            interpretation.append(
                f"  - {parent['type']}: **{parent['id']}**{version_info} ({parent.get('name', '')})"
            )

    # Process children
    children = result.get("children", [])
    if children:
        interpretation.append(
            f"**{len(children)} child(ren)** referenced by this {structure_type}:"
        )
        for child in children:
            node_id = f"{child['type']}_{child['id']}".replace("-", "_").replace(".", "_")
            child_version = child.get("version", "1.0")
            # Avoid duplicate nodes
            if not any(n.node_id == node_id for n in nodes):
                nodes.append(
                    StructureNode(
                        node_id=node_id,
                        structure_type=child["type"],
                        id=child["id"],
                        agency=child.get("agency", ""),
                        version=child_version,
                        name=child.get("name", child["id"]),
                        is_target=False,
                    )
                )
            edges.append(
                StructureEdge(
                    source=target_node.node_id,
                    target=node_id,
                    relationship=child.get("relationship", "references"),
                    label=child.get("relationship", "references"),
                )
            )
            # Include version in interpretation if show_versions is enabled
            version_info = f" v{child_version}" if show_versions else ""
            interpretation.append(
                f"  - {child['type']}: **{child['id']}**{version_info} ({child.get('name', '')})"
            )

    if not parents and not children:
        interpretation.append(f"No {direction} relationships found for this {structure_type}.")
        interpretation.append("This might mean:")
        interpretation.append("  - The structure is a leaf node (codelists have no children)")
        interpretation.append("  - The structure is a root node (no parents)")
        interpretation.append("  - The API didn't return reference information")

    # Generate Mermaid diagram
    mermaid_diagram = _generate_mermaid_diagram(target_node, nodes, edges, show_versions)

    return StructureDiagramResult(
        discovery_level="structure_relationships",
        target=target_node,
        direction=direction,
        depth=1,
        nodes=nodes,
        edges=edges,
        mermaid_diagram=mermaid_diagram,
        interpretation=interpretation,
        api_calls_made=result.get("api_calls", 1),
        note=None,
    )


async def _generate_dsd_hierarchy_diagram(
    client: SDMXProgressiveClient,
    dsd_id: str,
    agency: str,
    version: str,
    show_versions: bool,
    ctx: Context[Any, Any] | None,
) -> StructureDiagramResult:
    """
    Generate full SDMX hierarchy diagram for a DSD.

    Shows: Parent Dataflows → DSD → Components → Concepts/Codelists
    """
    import xml.etree.ElementTree as ET

    from config import get_best_references
    from utils import SDMX_NAMESPACES

    ns = SDMX_NAMESPACES
    api_calls = 0

    if ctx:
        await ctx.info("Fetching SDMX hierarchy for DSD " + dsd_id + "...")

    headers = {"Accept": "application/vnd.sdmx.structure+xml;version=2.1"}

    try:
        session = await client._get_session()

        # Get DSD with references (includes parent dataflows and child codelists)
        ref_param = get_best_references(client.endpoint_key, "all") or "children"
        dsd_url = (
            client.base_url + "/datastructure/" + agency + "/"
            + dsd_id + "/" + version + "?references=" + ref_param + "&detail=full"
        )
        resp = await session.get(dsd_url, headers=headers)
        resp.raise_for_status()
        api_calls += 1

        root = ET.fromstring(resp.content)
        dsd_elem = root.find(".//str:DataStructure", ns)

        if dsd_elem is None:
            error_node = StructureNode(
                node_id="error",
                structure_type="datastructure",
                id=dsd_id,
                agency=agency,
                version=version,
                name=f"DSD {dsd_id} not found",
                is_target=True,
            )
            return StructureDiagramResult(
                discovery_level="dsd_hierarchy",
                target=error_node,
                direction="both",
                depth=3,
                nodes=[error_node],
                edges=[],
                mermaid_diagram=f'graph TD\n    error["❌ DSD {dsd_id} not found"]',
                interpretation=[f"Error: DSD {dsd_id} not found"],
                api_calls_made=api_calls,
            )

        dsd_name_elem = dsd_elem.find("./com:Name", ns)
        dsd_name = (
            dsd_name_elem.text if dsd_name_elem is not None and dsd_name_elem.text else dsd_id
        )
        dsd_version = dsd_elem.get("version") or version

        # Find parent dataflows that use this DSD
        parent_dataflows: list[dict[str, str]] = []
        for df_elem in root.findall(".//str:Dataflow", ns):
            df_id = df_elem.get("id", "")
            df_name_elem = df_elem.find("./com:Name", ns)
            df_name = df_name_elem.text if df_name_elem is not None and df_name_elem.text else df_id
            df_version = df_elem.get("version", "1.0")
            parent_dataflows.append(
                {
                    "id": df_id,
                    "name": df_name,
                    "version": df_version,
                }
            )

        # Collect concept schemes and codelists
        concept_schemes_map: dict[str, dict[str, str]] = {}
        codelists_map: dict[str, dict[str, str]] = {}

        for cs_elem in root.findall(".//str:ConceptScheme", ns):
            cs_id = cs_elem.get("id", "")
            cs_agency = cs_elem.get("agencyID", agency)
            cs_version = cs_elem.get("version", "1.0")
            cs_name_elem = cs_elem.find("./com:Name", ns)
            cs_name = cs_name_elem.text if cs_name_elem is not None and cs_name_elem.text else cs_id
            concept_schemes_map[cs_id] = {
                "id": cs_id,
                "agency": cs_agency or agency,
                "version": cs_version or "1.0",
                "name": cs_name,
            }

        for cl_elem in root.findall(".//str:Codelist", ns):
            cl_id = cl_elem.get("id", "")
            cl_agency = cl_elem.get("agencyID", agency)
            cl_version = cl_elem.get("version", "1.0")
            cl_name_elem = cl_elem.find("./com:Name", ns)
            cl_name = cl_name_elem.text if cl_name_elem is not None and cl_name_elem.text else cl_id
            codelists_map[cl_id] = {
                "id": cl_id,
                "agency": cl_agency or agency,
                "version": cl_version or "1.0",
                "name": cl_name,
            }

        # Helper functions (same as dataflow)
        def get_concept_ref(elem: ET.Element) -> ConceptRef:
            concept_ref = elem.find(".//str:ConceptIdentity/Ref", ns)
            if concept_ref is None:
                concept_ref = elem.find(".//str:ConceptIdentity/com:Ref", ns)
            if concept_ref is not None:
                scheme_id = concept_ref.get("maintainableParentID") or "CS_COMMON"
                if scheme_id not in concept_schemes_map:
                    concept_schemes_map[scheme_id] = {
                        "id": scheme_id,
                        "agency": concept_ref.get("agencyID") or agency,
                        "version": concept_ref.get("maintainableParentVersion") or "1.0",
                        "name": scheme_id,
                    }
                return ConceptRef(
                    id=concept_ref.get("id") or "",
                    scheme_id=scheme_id,
                    scheme_agency=concept_ref.get("agencyID") or agency,
                    scheme_version=concept_ref.get("maintainableParentVersion") or "1.0",
                )
            return ConceptRef(id="UNKNOWN", scheme_id="CS_UNKNOWN")

        def get_representation(elem: ET.Element) -> RepresentationInfo:
            cl_ref = elem.find(".//str:LocalRepresentation/str:Enumeration/Ref", ns)
            if cl_ref is None:
                cl_ref = elem.find(".//str:LocalRepresentation/str:Enumeration/com:Ref", ns)
            if cl_ref is not None:
                cl_id = cl_ref.get("id") or ""
                cl_agency = cl_ref.get("agencyID") or agency
                cl_version = cl_ref.get("version") or "1.0"
                if cl_id not in codelists_map:
                    codelists_map[cl_id] = {
                        "id": cl_id,
                        "agency": cl_agency,
                        "version": cl_version,
                        "name": cl_id,
                    }
                return RepresentationInfo(
                    is_enumerated=True,
                    codelist_id=cl_id,
                    codelist_agency=cl_agency,
                    codelist_version=cl_version,
                )
            text_format = elem.find(".//str:LocalRepresentation/str:TextFormat", ns)
            format_type = text_format.get("textType") if text_format is not None else "String"
            return RepresentationInfo(is_enumerated=False, text_format=format_type)

        # Parse components
        dimensions: list[ComponentInfo] = []
        dim_list = dsd_elem.find(".//str:DimensionList", ns)
        if dim_list is not None:
            for dim in dim_list.findall(".//str:Dimension", ns):
                dimensions.append(
                    ComponentInfo(
                        id=dim.get("id") or "",
                        component_type="Dimension",
                        position=int(dim.get("position") or 0),
                        concept=get_concept_ref(dim),
                        representation=get_representation(dim),
                    )
                )
            time_dim = dim_list.find(".//str:TimeDimension", ns)
            if time_dim is not None:
                dimensions.append(
                    ComponentInfo(
                        id=time_dim.get("id") or "TIME_PERIOD",
                        component_type="TimeDimension",
                        position=int(time_dim.get("position") or 999),
                        concept=get_concept_ref(time_dim),
                        representation=RepresentationInfo(
                            is_enumerated=False, text_format="ObservationalTimePeriod"
                        ),
                    )
                )
        dimensions.sort(key=lambda d: d.position or 0)

        attributes: list[ComponentInfo] = []
        attr_list = dsd_elem.find(".//str:AttributeList", ns)
        if attr_list is not None:
            for attr in attr_list.findall(".//str:Attribute", ns):
                attributes.append(
                    ComponentInfo(
                        id=attr.get("id") or "",
                        component_type="Attribute",
                        assignment_status=attr.get("assignmentStatus") or None,
                        concept=get_concept_ref(attr),
                        representation=get_representation(attr),
                    )
                )

        measure: ComponentInfo | None = None
        measure_list = dsd_elem.find(".//str:MeasureList", ns)
        if measure_list is not None:
            primary = measure_list.find(".//str:PrimaryMeasure", ns)
            if primary is not None:
                measure = ComponentInfo(
                    id=primary.get("id") or "OBS_VALUE",
                    component_type="PrimaryMeasure",
                    concept=get_concept_ref(primary),
                    representation=RepresentationInfo(is_enumerated=False, text_format="Numeric"),
                )

        # Build nodes
        nodes: list[StructureNode] = []
        edges: list[StructureEdge] = []

        target_node = StructureNode(
            node_id=f"dsd_{dsd_id}".replace("-", "_"),
            structure_type="datastructure",
            id=dsd_id,
            agency=agency,
            version=dsd_version,
            name=dsd_name,
            is_target=True,
        )
        nodes.append(target_node)

        # Add parent dataflow nodes
        for df in parent_dataflows:
            df_node = StructureNode(
                node_id=f"df_{df['id']}".replace("-", "_"),
                structure_type="dataflow",
                id=df["id"],
                agency=agency,
                version=df["version"],
                name=df["name"],
                is_target=False,
            )
            nodes.append(df_node)
            edges.append(
                StructureEdge(
                    source=df_node.node_id,
                    target=target_node.node_id,
                    relationship="based on",
                    label="based on",
                )
            )

        # Generate interpretation
        interpretation = [
            f"**DSD:** {dsd_id} v{dsd_version} - {dsd_name}",
        ]
        if parent_dataflows:
            interpretation.append("")
            interpretation.append(f"**Used by {len(parent_dataflows)} dataflow(s):**")
            for df in parent_dataflows:
                interpretation.append(f"  - {df['id']}: {df['name']}")

        interpretation.append("")
        interpretation.append(f"**Dimensions ({len(dimensions)}):**")
        for dim in dimensions:
            rep = (
                f"→ {dim.representation.codelist_id}"
                if dim.representation.is_enumerated
                else f"→ [{dim.representation.text_format}]"
            )
            interpretation.append(f"  {dim.position}. {dim.id} (concept: {dim.concept.id}) {rep}")

        interpretation.append("")
        interpretation.append(f"**Attributes ({len(attributes)}):**")
        for attr in attributes:
            status = f"[{attr.assignment_status}]" if attr.assignment_status else ""
            rep = (
                f"→ {attr.representation.codelist_id}"
                if attr.representation.is_enumerated
                else "→ [Free text]"
            )
            interpretation.append(f"  - {attr.id} {status} (concept: {attr.concept.id}) {rep}")

        if measure:
            interpretation.append("")
            interpretation.append(f"**Measure:** {measure.id} (concept: {measure.concept.id})")

        interpretation.append("")
        interpretation.append(
            f"**Concept Schemes ({len(concept_schemes_map)}):** {', '.join(concept_schemes_map.keys())}"
        )
        interpretation.append(
            f"**Codelists ({len(codelists_map)}):** {', '.join(codelists_map.keys())}"
        )

        # Note if references were degraded (e.g. ESTAT doesn't support ?references=all)
        if ref_param != "all":
            interpretation.append("")
            interpretation.append(
                "Note: parent structures not shown (endpoint limitation)"
            )

        # Generate diagram
        mermaid_diagram = _generate_sdmx_dsd_diagram(
            dsd_id=dsd_id,
            dsd_name=dsd_name,
            dsd_version=dsd_version,
            parent_dataflows=parent_dataflows,
            dimensions=dimensions,
            attributes=attributes,
            measure=measure,
            concept_schemes=list(concept_schemes_map.values()),
            codelists=list(codelists_map.values()),
            show_versions=show_versions,
        )

        return StructureDiagramResult(
            discovery_level="dsd_hierarchy",
            target=target_node,
            direction="both",
            depth=3,
            nodes=nodes,
            edges=edges,
            mermaid_diagram=mermaid_diagram,
            interpretation=interpretation,
            api_calls_made=api_calls,
        )

    except Exception as e:
        logger.exception("Failed to generate DSD hierarchy diagram")
        error_node = StructureNode(
            node_id="error",
            structure_type="datastructure",
            id=dsd_id,
            agency=agency,
            version=version,
            name=f"Error: {str(e)}",
            is_target=True,
        )
        return StructureDiagramResult(
            discovery_level="dsd_hierarchy",
            target=error_node,
            direction="both",
            depth=1,
            nodes=[error_node],
            edges=[],
            mermaid_diagram=f'graph TD\n    error["❌ Error: {str(e)}"]',
            interpretation=[f"Error: {str(e)}"],
            api_calls_made=api_calls,
        )


def _generate_sdmx_dsd_diagram(
    dsd_id: str,
    dsd_name: str,
    dsd_version: str,
    parent_dataflows: list[dict[str, str]],
    dimensions: list[ComponentInfo],
    attributes: list[ComponentInfo],
    measure: ComponentInfo | None,
    concept_schemes: list[dict[str, str]],
    codelists: list[dict[str, str]],
    show_versions: bool = False,
) -> str:
    """Generate Mermaid diagram for a DSD with parent dataflows."""
    lines = ["graph TB"]

    # Styling
    lines.append("    %% Styling")
    lines.append("    classDef dataflow fill:#e3f2fd,stroke:#1565c0,stroke-width:2px")
    lines.append("    classDef dsd fill:#e8f5e9,stroke:#2e7d32,stroke-width:3px")
    lines.append("    classDef dimension fill:#fff3e0,stroke:#ef6c00,stroke-width:1px")
    lines.append("    classDef attribute fill:#fce4ec,stroke:#c2185b,stroke-width:1px")
    lines.append("    classDef measure fill:#f3e5f5,stroke:#7b1fa2,stroke-width:1px")
    lines.append("    classDef concept fill:#e0f7fa,stroke:#00838f,stroke-width:1px")
    lines.append("    classDef codelist fill:#fff8e1,stroke:#ff8f00,stroke-width:1px")
    lines.append(
        "    classDef freetext fill:#eceff1,stroke:#546e7a,stroke-width:1px,stroke-dasharray: 5 5"
    )
    lines.append("")

    def v(version: str) -> str:
        return f" v{version}" if show_versions and version else ""

    # Parent dataflows (if any)
    if parent_dataflows:
        lines.append('    subgraph DFS["📊 Dataflows using this DSD"]')
        lines.append("        direction LR")
        for df in parent_dataflows:
            df_node = f"df_{df['id']}".replace("-", "_").replace(".", "_")
            df_display = df.get("name", df["id"])[:30]
            lines.append(
                f'        {df_node}[/"📊 {df["id"]}{v(df.get("version", ""))}<br/>{df_display}"/]'
            )
            lines.append(f"        class {df_node} dataflow")
        lines.append("    end")
        lines.append("")

    # DSD node (target)
    safe_name = dsd_name.replace('"', "'")[:40]
    lines.append(f'    DSD["🏗️ <b>{dsd_id}</b>{v(dsd_version)}<br/>{safe_name}"]')
    lines.append("    class DSD dsd")

    # Connect dataflows to DSD
    for df in parent_dataflows:
        df_node = f"df_{df['id']}".replace("-", "_").replace(".", "_")
        lines.append(f"    {df_node} -->|based on| DSD")
    lines.append("")

    # Components - Dimensions
    lines.append('    subgraph DIMS["📐 Dimensions"]')
    lines.append("        direction TB")
    for dim in dimensions:
        dim_id = f"dim_{dim.id}"
        pos_str = f"[{dim.position}]" if dim.position is not None else ""
        lines.append(f'        {dim_id}["{pos_str} {dim.id}"]')
        lines.append(f"        class {dim_id} dimension")
    lines.append("    end")
    lines.append("    DSD --> DIMS")
    lines.append("")

    # Attributes
    if attributes:
        lines.append('    subgraph ATTRS["📎 Attributes"]')
        lines.append("        direction TB")
        for attr in attributes:
            attr_id = f"attr_{attr.id}"
            status = f"[{attr.assignment_status[0]}]" if attr.assignment_status else ""
            lines.append(f'        {attr_id}["{status} {attr.id}"]')
            lines.append(f"        class {attr_id} attribute")
        lines.append("    end")
        lines.append("    DSD --> ATTRS")
        lines.append("")

    # Measure
    if measure:
        lines.append('    subgraph MEAS["📏 Measure"]')
        lines.append(f'        meas_{measure.id}["{measure.id}"]')
        lines.append(f"        class meas_{measure.id} measure")
        lines.append("    end")
        lines.append("    DSD --> MEAS")
        lines.append("")

    # Concept Schemes
    if concept_schemes:
        lines.append('    subgraph CS["💡 Concept Schemes"]')
        lines.append("        direction TB")
        for cs in concept_schemes:
            cs_id = f"cs_{cs['id']}".replace("-", "_")
            cs_name = cs.get("name", cs["id"])[:30]
            lines.append(f'        {cs_id}["{cs["id"]}{v(cs.get("version", ""))}<br/>{cs_name}"]')
            lines.append(f"        class {cs_id} concept")
        lines.append("    end")
        lines.append("")

    # Codelists
    if codelists:
        lines.append('    subgraph CL["📋 Codelists"]')
        lines.append("        direction TB")
        for cl in codelists:
            cl_id = f"cl_{cl['id']}".replace("-", "_")
            cl_name = cl.get("name", cl["id"])[:25]
            lines.append(f'        {cl_id}["{cl["id"]}{v(cl.get("version", ""))}<br/>{cl_name}"]')
            lines.append(f"        class {cl_id} codelist")
        lines.append("    end")
        lines.append("")

    # Free text placeholder
    has_freetext = any(not attr.representation.is_enumerated for attr in attributes)
    if has_freetext:
        lines.append('    FREETEXT["📝 Free Text"]')
        lines.append("    class FREETEXT freetext")
        lines.append("")

    # Connect components to concepts and codelists
    lines.append("    %% Component relationships")
    for dim in dimensions:
        dim_node = f"dim_{dim.id}"
        cs_node = f"cs_{dim.concept.scheme_id}".replace("-", "_")
        lines.append(f"    {dim_node} -.->|concept| {cs_node}")
        if dim.representation.is_enumerated and dim.representation.codelist_id:
            cl_node = f"cl_{dim.representation.codelist_id}".replace("-", "_")
            lines.append(f"    {dim_node} -->|coded by| {cl_node}")

    for attr in attributes:
        attr_node = f"attr_{attr.id}"
        cs_node = f"cs_{attr.concept.scheme_id}".replace("-", "_")
        lines.append(f"    {attr_node} -.->|concept| {cs_node}")
        if attr.representation.is_enumerated and attr.representation.codelist_id:
            cl_node = f"cl_{attr.representation.codelist_id}".replace("-", "_")
            lines.append(f"    {attr_node} -->|coded by| {cl_node}")
        else:
            lines.append(f"    {attr_node} -->|free text| FREETEXT")

    if measure:
        meas_node = f"meas_{measure.id}"
        cs_node = f"cs_{measure.concept.scheme_id}".replace("-", "_")
        lines.append(f"    {meas_node} -.->|concept| {cs_node}")

    return "\n".join(lines)


async def _generate_dataflow_hierarchy_diagram(
    client: SDMXProgressiveClient,
    dataflow_id: str,
    agency: str,
    show_versions: bool,
    ctx: Context[Any, Any] | None,
) -> StructureDiagramResult:
    """
    Generate full SDMX hierarchy diagram for a dataflow.

    Shows: Categories → Dataflow → DSD → Components → Concepts/Codelists + Constraints
    """
    import xml.etree.ElementTree as ET

    from config import get_best_references
    from utils import SDMX_NAMESPACES

    ns = SDMX_NAMESPACES
    api_calls = 0

    if ctx:
        await ctx.info("Fetching SDMX hierarchy for dataflow " + dataflow_id + "...")

    # Step 1: Get dataflow with references (includes categorisations, constraints)
    ref_param = get_best_references(client.endpoint_key, "all") or "children"
    dataflow_url = (
        client.base_url + "/dataflow/" + agency + "/"
        + dataflow_id + "/latest?references=" + ref_param + "&detail=full"
    )
    headers = {"Accept": "application/vnd.sdmx.structure+xml;version=2.1"}

    try:
        session = await client._get_session()
        resp = await session.get(dataflow_url, headers=headers)
        resp.raise_for_status()
        api_calls += 1

        root = ET.fromstring(resp.content)

        # Extract dataflow info
        df_elem = root.find(".//str:Dataflow", ns)
        if df_elem is None:
            error_node = StructureNode(
                node_id="error",
                structure_type="dataflow",
                id=dataflow_id,
                agency=agency,
                version="latest",
                name=f"Dataflow {dataflow_id} not found",
                is_target=True,
            )
            return StructureDiagramResult(
                discovery_level="dataflow_hierarchy",
                target=error_node,
                direction="children",
                depth=3,
                nodes=[error_node],
                edges=[],
                mermaid_diagram=f'graph TD\n    error["❌ Dataflow {dataflow_id} not found"]',
                interpretation=[f"Error: Dataflow {dataflow_id} not found"],
                api_calls_made=api_calls,
            )

        df_name_elem = df_elem.find("./com:Name", ns)
        df_name = (
            df_name_elem.text if df_name_elem is not None and df_name_elem.text else dataflow_id
        )
        df_version = df_elem.get("version") or "1.0"

        # Get DSD reference
        struct_ref = df_elem.find(".//str:Structure/com:Ref", ns)
        if struct_ref is None:
            struct_ref = df_elem.find(".//str:Structure/Ref", ns)

        dsd_id = struct_ref.get("id", "") if struct_ref is not None else ""
        dsd_agency = struct_ref.get("agencyID") or agency if struct_ref is not None else agency
        dsd_version = struct_ref.get("version") or "1.0" if struct_ref is not None else "1.0"

        # Extract categorisations (what category this dataflow belongs to)
        categorisations: list[dict[str, str]] = []
        for cat_elem in root.findall(".//str:Categorisation", ns):
            cat_id = cat_elem.get("id", "")
            cat_name_elem = cat_elem.find("./com:Name", ns)
            cat_name = (
                cat_name_elem.text if cat_name_elem is not None and cat_name_elem.text else cat_id
            )

            # Find the target category (Target is the category, Source is the dataflow)
            target_ref = cat_elem.find(".//str:Target/Ref", ns)
            if target_ref is None:
                target_ref = cat_elem.find(".//str:Target/com:Ref", ns)

            category_id = target_ref.get("id", "") if target_ref is not None else ""
            category_scheme = (
                target_ref.get("maintainableParentID", "") if target_ref is not None else ""
            )

            categorisations.append(
                {
                    "id": cat_id,
                    "name": cat_name,
                    "category_id": category_id,
                    "category_scheme": category_scheme,
                }
            )

        # Look up category names from CategorySchemes in the response
        category_names: dict[str, str] = {}
        for cs_elem in root.findall(".//str:CategoryScheme", ns):
            for cat in cs_elem.findall(".//str:Category", ns):
                cat_id = cat.get("id", "")
                name_elem = cat.find("./com:Name", ns)
                if name_elem is not None and name_elem.text:
                    category_names[cat_id] = name_elem.text

        # Update categorisations with actual category names
        for cat in categorisations:
            if cat["category_id"] in category_names:
                cat["category_name"] = category_names[cat["category_id"]]
            else:
                cat["category_name"] = cat["category_id"]

        # Extract constraints
        constraints: list[dict[str, str]] = []
        for con_elem in root.findall(".//str:ContentConstraint", ns):
            con_id = con_elem.get("id", "")
            con_name_elem = con_elem.find("./com:Name", ns)
            con_name = (
                con_name_elem.text if con_name_elem is not None and con_name_elem.text else con_id
            )
            con_type = con_elem.get("type", "Unknown")

            constraints.append(
                {
                    "id": con_id,
                    "name": con_name,
                    "type": con_type,  # "Allowed" or "Actual"
                }
            )

        if ctx:
            await ctx.info(
                f"Found DSD: {dsd_id} v{dsd_version}, {len(categorisations)} categorisation(s), {len(constraints)} constraint(s)"
            )

        # Step 2: Get DSD with full details and children
        dsd_url = f"{client.base_url}/datastructure/{dsd_agency}/{dsd_id}/{dsd_version}?references=children&detail=full"
        resp = await session.get(dsd_url, headers=headers)
        resp.raise_for_status()
        api_calls += 1

        root = ET.fromstring(resp.content)
        dsd_elem = root.find(".//str:DataStructure", ns)

        if dsd_elem is None:
            error_node = StructureNode(
                node_id="error",
                structure_type="dataflow",
                id=dataflow_id,
                agency=agency,
                version=df_version,
                name=df_name,
                is_target=True,
            )
            return StructureDiagramResult(
                discovery_level="dataflow_hierarchy",
                target=error_node,
                direction="children",
                depth=3,
                nodes=[error_node],
                edges=[],
                mermaid_diagram=f'graph TD\n    error["❌ DSD {dsd_id} not found"]',
                interpretation=[f"Error: DSD {dsd_id} not found"],
                api_calls_made=api_calls,
            )

        # Collect referenced structures
        concept_schemes_map: dict[str, dict[str, str]] = {}
        codelists_map: dict[str, dict[str, str]] = {}

        # Parse ConceptSchemes from response
        for cs_elem in root.findall(".//str:ConceptScheme", ns):
            cs_id = cs_elem.get("id", "")
            cs_agency = cs_elem.get("agencyID", agency)
            cs_version = cs_elem.get("version", "1.0")
            cs_name_elem = cs_elem.find("./com:Name", ns)
            cs_name = cs_name_elem.text if cs_name_elem is not None and cs_name_elem.text else cs_id
            concept_schemes_map[cs_id] = {
                "id": cs_id,
                "agency": cs_agency or agency,
                "version": cs_version or "1.0",
                "name": cs_name,
            }

        # Parse Codelists from response
        for cl_elem in root.findall(".//str:Codelist", ns):
            cl_id = cl_elem.get("id", "")
            cl_agency = cl_elem.get("agencyID", agency)
            cl_version = cl_elem.get("version", "1.0")
            cl_name_elem = cl_elem.find("./com:Name", ns)
            cl_name = cl_name_elem.text if cl_name_elem is not None and cl_name_elem.text else cl_id
            codelists_map[cl_id] = {
                "id": cl_id,
                "agency": cl_agency or agency,
                "version": cl_version or "1.0",
                "name": cl_name,
            }

        # Helper to extract concept reference
        def get_concept_ref(elem: ET.Element) -> ConceptRef:
            concept_ref = elem.find(".//str:ConceptIdentity/Ref", ns)
            if concept_ref is None:
                concept_ref = elem.find(".//str:ConceptIdentity/com:Ref", ns)
            if concept_ref is not None:
                scheme_id = concept_ref.get("maintainableParentID") or "CS_COMMON"
                if scheme_id not in concept_schemes_map:
                    concept_schemes_map[scheme_id] = {
                        "id": scheme_id,
                        "agency": concept_ref.get("agencyID") or agency,
                        "version": concept_ref.get("maintainableParentVersion") or "1.0",
                        "name": scheme_id,
                    }
                return ConceptRef(
                    id=concept_ref.get("id") or "",
                    scheme_id=scheme_id,
                    scheme_agency=concept_ref.get("agencyID") or agency,
                    scheme_version=concept_ref.get("maintainableParentVersion") or "1.0",
                )
            return ConceptRef(id="UNKNOWN", scheme_id="CS_UNKNOWN")

        # Helper to extract representation
        def get_representation(elem: ET.Element) -> RepresentationInfo:
            cl_ref = elem.find(".//str:LocalRepresentation/str:Enumeration/Ref", ns)
            if cl_ref is None:
                cl_ref = elem.find(".//str:LocalRepresentation/str:Enumeration/com:Ref", ns)

            if cl_ref is not None:
                cl_id = cl_ref.get("id") or ""
                cl_agency = cl_ref.get("agencyID") or agency
                cl_version = cl_ref.get("version") or "1.0"
                if cl_id not in codelists_map:
                    codelists_map[cl_id] = {
                        "id": cl_id,
                        "agency": cl_agency,
                        "version": cl_version,
                        "name": cl_id,
                    }
                return RepresentationInfo(
                    is_enumerated=True,
                    codelist_id=cl_id,
                    codelist_agency=cl_agency,
                    codelist_version=cl_version,
                )
            else:
                text_format = elem.find(".//str:LocalRepresentation/str:TextFormat", ns)
                format_type = text_format.get("textType") if text_format is not None else "String"
                return RepresentationInfo(is_enumerated=False, text_format=format_type)

        # Parse dimensions
        dimensions: list[ComponentInfo] = []
        dim_list = dsd_elem.find(".//str:DimensionList", ns)
        if dim_list is not None:
            for dim in dim_list.findall(".//str:Dimension", ns):
                dimensions.append(
                    ComponentInfo(
                        id=dim.get("id") or "",
                        component_type="Dimension",
                        position=int(dim.get("position") or 0),
                        concept=get_concept_ref(dim),
                        representation=get_representation(dim),
                    )
                )

            time_dim = dim_list.find(".//str:TimeDimension", ns)
            if time_dim is not None:
                dimensions.append(
                    ComponentInfo(
                        id=time_dim.get("id") or "TIME_PERIOD",
                        component_type="TimeDimension",
                        position=int(time_dim.get("position") or 999),
                        concept=get_concept_ref(time_dim),
                        representation=RepresentationInfo(
                            is_enumerated=False, text_format="ObservationalTimePeriod"
                        ),
                    )
                )

        dimensions.sort(key=lambda d: d.position or 0)

        # Parse attributes
        attributes: list[ComponentInfo] = []
        attr_list = dsd_elem.find(".//str:AttributeList", ns)
        if attr_list is not None:
            for attr in attr_list.findall(".//str:Attribute", ns):
                attributes.append(
                    ComponentInfo(
                        id=attr.get("id") or "",
                        component_type="Attribute",
                        assignment_status=attr.get("assignmentStatus") or None,
                        concept=get_concept_ref(attr),
                        representation=get_representation(attr),
                    )
                )

        # Parse measure
        measure: ComponentInfo | None = None
        measure_list = dsd_elem.find(".//str:MeasureList", ns)
        if measure_list is not None:
            primary = measure_list.find(".//str:PrimaryMeasure", ns)
            if primary is not None:
                measure = ComponentInfo(
                    id=primary.get("id") or "OBS_VALUE",
                    component_type="PrimaryMeasure",
                    concept=get_concept_ref(primary),
                    representation=RepresentationInfo(is_enumerated=False, text_format="Numeric"),
                )

        # Build nodes and edges for StructureDiagramResult
        nodes: list[StructureNode] = []
        edges: list[StructureEdge] = []

        # Target node (dataflow)
        target_node = StructureNode(
            node_id=f"df_{dataflow_id}".replace("-", "_"),
            structure_type="dataflow",
            id=dataflow_id,
            agency=agency,
            version=df_version,
            name=df_name,
            is_target=True,
        )
        nodes.append(target_node)

        # DSD node
        dsd_node = StructureNode(
            node_id=f"dsd_{dsd_id}".replace("-", "_"),
            structure_type="datastructure",
            id=dsd_id,
            agency=dsd_agency,
            version=dsd_version,
            name="Data Structure Definition",
            is_target=False,
        )
        nodes.append(dsd_node)
        edges.append(
            StructureEdge(
                source=target_node.node_id,
                target=dsd_node.node_id,
                relationship="based on",
                label="based on",
            )
        )

        # Concept scheme nodes
        for cs_id, cs_info in concept_schemes_map.items():
            cs_node = StructureNode(
                node_id=f"cs_{cs_id}".replace("-", "_"),
                structure_type="conceptscheme",
                id=cs_id,
                agency=cs_info["agency"],
                version=cs_info["version"],
                name=cs_info["name"],
                is_target=False,
            )
            nodes.append(cs_node)

        # Codelist nodes
        for cl_id, cl_info in codelists_map.items():
            cl_node = StructureNode(
                node_id=f"cl_{cl_id}".replace("-", "_"),
                structure_type="codelist",
                id=cl_id,
                agency=cl_info["agency"],
                version=cl_info["version"],
                name=cl_info["name"],
                is_target=False,
            )
            nodes.append(cl_node)

        # Generate interpretation
        interpretation = [
            f"**Dataflow:** {dataflow_id} - {df_name}",
            f"**DSD:** {dsd_id} v{dsd_version}",
        ]

        # Add categorisation info
        if categorisations:
            interpretation.append("")
            interpretation.append("**Categorised under:**")
            for cat in categorisations:
                interpretation.append(f"  - {cat['category_name']} (from {cat['category_scheme']})")

        # Add constraint info
        if constraints:
            interpretation.append("")
            interpretation.append(f"**Constraints ({len(constraints)}):**")
            for con in constraints:
                interpretation.append(f"  - {con['name']} [{con['type']}]")

        interpretation.append("")
        interpretation.append(f"**Dimensions ({len(dimensions)}):** Define the key structure")
        for dim in dimensions:
            rep = (
                f"→ {dim.representation.codelist_id}"
                if dim.representation.is_enumerated
                else f"→ [{dim.representation.text_format}]"
            )
            interpretation.append(f"  {dim.position}. {dim.id} (concept: {dim.concept.id}) {rep}")

        interpretation.append("")
        interpretation.append(f"**Attributes ({len(attributes)}):** Metadata about observations")
        for attr in attributes:
            status = f"[{attr.assignment_status}]" if attr.assignment_status else ""
            rep = (
                f"→ {attr.representation.codelist_id}"
                if attr.representation.is_enumerated
                else "→ [Free text]"
            )
            interpretation.append(f"  - {attr.id} {status} (concept: {attr.concept.id}) {rep}")

        if measure:
            interpretation.append("")
            interpretation.append(f"**Measure:** {measure.id} (concept: {measure.concept.id})")

        interpretation.append("")
        interpretation.append(
            f"**Concept Schemes ({len(concept_schemes_map)}):** {', '.join(concept_schemes_map.keys())}"
        )
        interpretation.append(
            f"**Codelists ({len(codelists_map)}):** {', '.join(codelists_map.keys())}"
        )

        # Note if references were degraded (e.g. ESTAT doesn't support ?references=all)
        if ref_param != "all":
            interpretation.append("")
            interpretation.append(
                "Note: parent structures not shown (endpoint limitation)"
            )

        # Generate Mermaid diagram
        mermaid_diagram = _generate_sdmx_dataflow_diagram(
            dataflow_id=dataflow_id,
            dataflow_name=df_name,
            dsd_id=dsd_id,
            dsd_version=dsd_version,
            dimensions=dimensions,
            attributes=attributes,
            measure=measure,
            concept_schemes=list(concept_schemes_map.values()),
            codelists=list(codelists_map.values()),
            categorisations=categorisations,
            constraints=constraints,
            show_versions=show_versions,
        )

        return StructureDiagramResult(
            discovery_level="dataflow_hierarchy",
            target=target_node,
            direction="children",
            depth=3,
            nodes=nodes,
            edges=edges,
            mermaid_diagram=mermaid_diagram,
            interpretation=interpretation,
            api_calls_made=api_calls,
        )

    except Exception as e:
        logger.exception("Failed to generate dataflow hierarchy diagram")
        error_node = StructureNode(
            node_id="error",
            structure_type="dataflow",
            id=dataflow_id,
            agency=agency,
            version="latest",
            name=f"Error: {str(e)}",
            is_target=True,
        )
        return StructureDiagramResult(
            discovery_level="dataflow_hierarchy",
            target=error_node,
            direction="children",
            depth=1,
            nodes=[error_node],
            edges=[],
            mermaid_diagram=f'graph TD\n    error["❌ Error: {str(e)}"]',
            interpretation=[f"Error: {str(e)}"],
            api_calls_made=api_calls,
        )


def _generate_sdmx_dataflow_diagram(
    dataflow_id: str,
    dataflow_name: str,
    dsd_id: str,
    dsd_version: str,
    dimensions: list[ComponentInfo],
    attributes: list[ComponentInfo],
    measure: ComponentInfo | None,
    concept_schemes: list[dict[str, str]],
    codelists: list[dict[str, str]],
    categorisations: list[dict[str, str]] | None = None,
    constraints: list[dict[str, str]] | None = None,
    show_versions: bool = False,
) -> str:
    """
    Generate a Mermaid diagram following the SDMX information model hierarchy.

    Structure:
    - Categories (classification)
    - Dataflow → DSD (based on)
    - DSD → Components (dimensions, attributes, measure)
    - Components → Concepts (semantic meaning)
    - Components → Representations (codelists or free text)
    - Constraints (what data is allowed/available)
    """
    categorisations = categorisations or []
    constraints = constraints or []

    lines = ["graph TB"]

    # Styling definitions
    lines.append("    %% Styling")
    lines.append("    classDef dataflow fill:#e3f2fd,stroke:#1565c0,stroke-width:2px")
    lines.append("    classDef dsd fill:#e8f5e9,stroke:#2e7d32,stroke-width:2px")
    lines.append("    classDef dimension fill:#fff3e0,stroke:#ef6c00,stroke-width:1px")
    lines.append("    classDef attribute fill:#fce4ec,stroke:#c2185b,stroke-width:1px")
    lines.append("    classDef measure fill:#f3e5f5,stroke:#7b1fa2,stroke-width:1px")
    lines.append("    classDef concept fill:#e0f7fa,stroke:#00838f,stroke-width:1px")
    lines.append("    classDef codelist fill:#fff8e1,stroke:#ff8f00,stroke-width:1px")
    lines.append(
        "    classDef freetext fill:#eceff1,stroke:#546e7a,stroke-width:1px,stroke-dasharray: 5 5"
    )
    lines.append("")

    # Version suffix helper
    def v(version: str) -> str:
        return f" v{version}" if show_versions and version else ""

    # Category nodes (if any)
    if categorisations:
        lines.append('    subgraph CAT["🏷️ Categories"]')
        lines.append("        direction LR")
        for cat in categorisations:
            cat_node_id = f"cat_{cat['category_id']}".replace("-", "_").replace(".", "_")
            cat_display = cat.get("category_name", cat["category_id"])[:30]
            lines.append(f'        {cat_node_id}["{cat_display}"]')
            lines.append(f"        style {cat_node_id} fill:#e8eaf6,stroke:#3f51b5")
        lines.append("    end")
        lines.append("")

    # Dataflow node
    safe_name = dataflow_name.replace('"', "'")[:50]
    lines.append(f'    DF[/"📊 <b>{dataflow_id}</b><br/>{safe_name}"/]')
    lines.append("    class DF dataflow")

    # Connect categories to dataflow
    for cat in categorisations:
        cat_node_id = f"cat_{cat['category_id']}".replace("-", "_").replace(".", "_")
        lines.append(f"    {cat_node_id} -->|classifies| DF")
    lines.append("")

    # DSD node
    lines.append(f'    DSD["🏗️ <b>{dsd_id}</b>{v(dsd_version)}<br/>Data Structure Definition"]')
    lines.append("    class DSD dsd")
    lines.append("    DF -->|based on| DSD")
    lines.append("")

    # Component containers (subgraphs)
    lines.append('    subgraph DIMS["📐 Dimensions"]')
    lines.append("        direction TB")
    for dim in dimensions:
        dim_id = f"dim_{dim.id}"
        pos_str = f"[{dim.position}]" if dim.position is not None else ""
        lines.append(f'        {dim_id}["{pos_str} {dim.id}"]')
        lines.append(f"        class {dim_id} dimension")
    lines.append("    end")
    lines.append("    DSD --> DIMS")
    lines.append("")

    if attributes:
        lines.append('    subgraph ATTRS["📎 Attributes"]')
        lines.append("        direction TB")
        for attr in attributes:
            attr_id = f"attr_{attr.id}"
            status = f"[{attr.assignment_status[0]}]" if attr.assignment_status else ""
            lines.append(f'        {attr_id}["{status} {attr.id}"]')
            lines.append(f"        class {attr_id} attribute")
        lines.append("    end")
        lines.append("    DSD --> ATTRS")
        lines.append("")

    if measure:
        lines.append('    subgraph MEAS["📏 Measure"]')
        lines.append(f'        meas_{measure.id}["{measure.id}"]')
        lines.append(f"        class meas_{measure.id} measure")
        lines.append("    end")
        lines.append("    DSD --> MEAS")
        lines.append("")

    # Concept Schemes
    if concept_schemes:
        lines.append('    subgraph CS["💡 Concept Schemes"]')
        lines.append("        direction TB")
        for cs in concept_schemes:
            cs_id = f"cs_{cs['id']}".replace("-", "_")
            cs_name = cs.get("name", cs["id"])[:30]
            lines.append(f'        {cs_id}["{cs["id"]}{v(cs.get("version", ""))}<br/>{cs_name}"]')
            lines.append(f"        class {cs_id} concept")
        lines.append("    end")
        lines.append("")

    # Codelists
    if codelists:
        lines.append('    subgraph CL["📋 Codelists"]')
        lines.append("        direction TB")
        for cl in codelists:
            cl_id = f"cl_{cl['id']}".replace("-", "_")
            cl_name = cl.get("name", cl["id"])[:25]
            lines.append(f'        {cl_id}["{cl["id"]}{v(cl.get("version", ""))}<br/>{cl_name}"]')
            lines.append(f"        class {cl_id} codelist")
        lines.append("    end")
        lines.append("")

    # Free text placeholder for non-enumerated
    has_freetext = any(not attr.representation.is_enumerated for attr in attributes)
    if has_freetext:
        lines.append('    FREETEXT["📝 Free Text"]')
        lines.append("    class FREETEXT freetext")
        lines.append("")

    # Connect components to concepts and representations
    lines.append("    %% Component → Concept → Representation relationships")

    # Dimensions
    for dim in dimensions:
        dim_node = f"dim_{dim.id}"
        cs_node = f"cs_{dim.concept.scheme_id}".replace("-", "_")
        lines.append(f"    {dim_node} -.->|concept| {cs_node}")

        if dim.representation.is_enumerated and dim.representation.codelist_id:
            cl_node = f"cl_{dim.representation.codelist_id}".replace("-", "_")
            lines.append(f"    {dim_node} -->|coded by| {cl_node}")

    # Attributes
    for attr in attributes:
        attr_node = f"attr_{attr.id}"
        cs_node = f"cs_{attr.concept.scheme_id}".replace("-", "_")
        lines.append(f"    {attr_node} -.->|concept| {cs_node}")

        if attr.representation.is_enumerated and attr.representation.codelist_id:
            cl_node = f"cl_{attr.representation.codelist_id}".replace("-", "_")
            lines.append(f"    {attr_node} -->|coded by| {cl_node}")
        else:
            lines.append(f"    {attr_node} -->|free text| FREETEXT")

    # Measure
    if measure:
        meas_node = f"meas_{measure.id}"
        cs_node = f"cs_{measure.concept.scheme_id}".replace("-", "_")
        lines.append(f"    {meas_node} -.->|concept| {cs_node}")

    # Constraints (if any)
    if constraints:
        lines.append("")
        lines.append('    subgraph CONS["🔒 Constraints"]')
        lines.append("        direction TB")
        for con in constraints:
            con_node_id = f"con_{con['id']}".replace("-", "_").replace(".", "_")
            con_type = con.get("type", "Unknown")
            con_name = con.get("name", con["id"])[:25]
            icon = "✓" if con_type == "Actual" else "⚡"
            lines.append(f'        {con_node_id}["{icon} {con_name}<br/>[{con_type}]"]')
            if con_type == "Actual":
                lines.append(f"        style {con_node_id} fill:#e8f5e9,stroke:#4caf50")
            else:
                lines.append(f"        style {con_node_id} fill:#fff3e0,stroke:#ff9800")
        lines.append("    end")
        lines.append("    DF --> CONS")

    return "\n".join(lines)


def _generate_diff_diagram(
    structure_a: StructureNode,
    structure_b: StructureNode,
    changes: list[ReferenceChange],
) -> str:
    """Generate a Mermaid diagram highlighting differences between two structures.

    Color coding:
    - Green (#c8e6c9): Added in B
    - Red (#ffcdd2): Removed from A
    - Yellow (#fff9c4): Version changed
    - Default: Unchanged
    """
    # Icon mapping
    icons = {
        "dataflow": "📊",
        "datastructure": "🏗️",
        "dsd": "🏗️",
        "codelist": "📋",
        "conceptscheme": "💡",
        "categoryscheme": "📁",
        "constraint": "🔒",
    }

    lines = ["graph LR"]

    # Add structure A and B nodes
    icon_a = icons.get(structure_a.structure_type, "📦")
    icon_b = icons.get(structure_b.structure_type, "📦")

    lines.append('    subgraph comparison["Structure Comparison"]')
    lines.append(f'        A["{icon_a} {structure_a.id}<br/>v{structure_a.version}"]')
    lines.append(f'        B["{icon_b} {structure_b.id}<br/>v{structure_b.version}"]')
    lines.append("    end")

    # Group changes by type
    added = [c for c in changes if c.change_type == "added"]
    removed = [c for c in changes if c.change_type == "removed"]
    version_changed = [c for c in changes if c.change_type == "version_changed"]
    unchanged = [c for c in changes if c.change_type == "unchanged"]

    # Add subgraphs for each change type
    if added:
        lines.append('    subgraph added_group["➕ Added"]')
        for c in added:
            icon = icons.get(c.structure_type, "📦")
            node_id = f"add_{c.id}".replace("-", "_").replace(".", "_")
            lines.append(f'        {node_id}["{icon} {c.id}<br/>v{c.version_b}"]')
        lines.append("    end")

    if removed:
        lines.append('    subgraph removed_group["➖ Removed"]')
        for c in removed:
            icon = icons.get(c.structure_type, "📦")
            node_id = f"rem_{c.id}".replace("-", "_").replace(".", "_")
            lines.append(f'        {node_id}["{icon} {c.id}<br/>v{c.version_a}"]')
        lines.append("    end")

    if version_changed:
        lines.append('    subgraph changed_group["🔄 Version Changed"]')
        for c in version_changed:
            icon = icons.get(c.structure_type, "📦")
            node_id = f"chg_{c.id}".replace("-", "_").replace(".", "_")
            lines.append(f'        {node_id}["{icon} {c.id}<br/>v{c.version_a} → v{c.version_b}"]')
        lines.append("    end")

    if unchanged and len(unchanged) <= 5:
        # Only show unchanged if there are few of them
        lines.append('    subgraph unchanged_group["✓ Unchanged"]')
        for c in unchanged:
            icon = icons.get(c.structure_type, "📦")
            node_id = f"unc_{c.id}".replace("-", "_").replace(".", "_")
            lines.append(f'        {node_id}["{icon} {c.id}<br/>v{c.version_a}"]')
        lines.append("    end")
    elif unchanged:
        # Summarize if too many
        lines.append('    subgraph unchanged_group["✓ Unchanged"]')
        lines.append(f'        unc_summary["{len(unchanged)} references unchanged"]')
        lines.append("    end")

    # Add edges from A to removed, from B to added
    for c in removed:
        node_id = f"rem_{c.id}".replace("-", "_").replace(".", "_")
        lines.append(f"    A -.->|removed| {node_id}")

    for c in added:
        node_id = f"add_{c.id}".replace("-", "_").replace(".", "_")
        lines.append(f"    B -->|added| {node_id}")

    for c in version_changed:
        node_id = f"chg_{c.id}".replace("-", "_").replace(".", "_")
        lines.append(f"    A -.->|was| {node_id}")
        lines.append(f"    B -->|now| {node_id}")

    # Add styling
    lines.append("    style A fill:#e3f2fd,stroke:#1976d2,stroke-width:2px")
    lines.append("    style B fill:#e3f2fd,stroke:#1976d2,stroke-width:2px")

    for c in added:
        node_id = f"add_{c.id}".replace("-", "_").replace(".", "_")
        lines.append(f"    style {node_id} fill:#c8e6c9,stroke:#388e3c")

    for c in removed:
        node_id = f"rem_{c.id}".replace("-", "_").replace(".", "_")
        lines.append(f"    style {node_id} fill:#ffcdd2,stroke:#d32f2f")

    for c in version_changed:
        node_id = f"chg_{c.id}".replace("-", "_").replace(".", "_")
        lines.append(f"    style {node_id} fill:#fff9c4,stroke:#fbc02d")

    return "\n".join(lines)


def _generate_codelist_diff_diagram(
    structure_a: StructureNode,
    structure_b: StructureNode,
    code_changes: list[CodeChange],
) -> str:
    """Generate a Mermaid diagram for codelist comparison showing code differences."""
    lines = ["graph LR"]

    # Add codelist nodes
    lines.append('    subgraph comparison["Codelist Comparison"]')
    lines.append(f'        A["📋 {structure_a.id}<br/>v{structure_a.version}"]')
    lines.append(f'        B["📋 {structure_b.id}<br/>v{structure_b.version}"]')
    lines.append("    end")

    # Group changes
    added = [c for c in code_changes if c.change_type == "added"]
    removed = [c for c in code_changes if c.change_type == "removed"]
    name_changed = [c for c in code_changes if c.change_type == "name_changed"]
    unchanged = [c for c in code_changes if c.change_type == "unchanged"]

    # Show added codes (limit to 10)
    if added:
        lines.append('    subgraph added_group["➕ Added Codes"]')
        for c in added[:10]:
            node_id = f"add_{c.code_id}".replace("-", "_").replace(".", "_").replace(" ", "_")
            safe_name = (c.name_b or c.code_id)[:25].replace('"', "'")
            lines.append(f'        {node_id}["{c.code_id}<br/>{safe_name}"]')
        if len(added) > 10:
            lines.append(f'        add_more["... +{len(added) - 10} more"]')
        lines.append("    end")

    # Show removed codes (limit to 10)
    if removed:
        lines.append('    subgraph removed_group["➖ Removed Codes"]')
        for c in removed[:10]:
            node_id = f"rem_{c.code_id}".replace("-", "_").replace(".", "_").replace(" ", "_")
            safe_name = (c.name_a or c.code_id)[:25].replace('"', "'")
            lines.append(f'        {node_id}["{c.code_id}<br/>{safe_name}"]')
        if len(removed) > 10:
            lines.append(f'        rem_more["... +{len(removed) - 10} more"]')
        lines.append("    end")

    # Show name changes (limit to 5)
    if name_changed:
        lines.append('    subgraph changed_group["🔄 Name Changed"]')
        for c in name_changed[:5]:
            node_id = f"chg_{c.code_id}".replace("-", "_").replace(".", "_").replace(" ", "_")
            lines.append(f'        {node_id}["{c.code_id}"]')
        if len(name_changed) > 5:
            lines.append(f'        chg_more["... +{len(name_changed) - 5} more"]')
        lines.append("    end")

    # Summarize unchanged
    if unchanged:
        lines.append('    subgraph unchanged_group["✓ Unchanged"]')
        lines.append(f'        unc_summary["{len(unchanged)} codes unchanged"]')
        lines.append("    end")

    # Add styling
    lines.append("    style A fill:#e3f2fd,stroke:#1976d2,stroke-width:2px")
    lines.append("    style B fill:#e3f2fd,stroke:#1976d2,stroke-width:2px")

    for c in added[:10]:
        node_id = f"add_{c.code_id}".replace("-", "_").replace(".", "_").replace(" ", "_")
        lines.append(f"    style {node_id} fill:#c8e6c9,stroke:#388e3c")

    for c in removed[:10]:
        node_id = f"rem_{c.code_id}".replace("-", "_").replace(".", "_").replace(" ", "_")
        lines.append(f"    style {node_id} fill:#ffcdd2,stroke:#d32f2f")

    for c in name_changed[:5]:
        node_id = f"chg_{c.code_id}".replace("-", "_").replace(".", "_").replace(" ", "_")
        lines.append(f"    style {node_id} fill:#fff9c4,stroke:#fbc02d")

    return "\n".join(lines)


async def _compare_codelists(
    client: "SDMXProgressiveClient",
    codelist_id_a: str,
    codelist_id_b: str,
    version_a: str,
    version_b: str,
    agency: str,
    show_diagram: bool,
    ctx: Context[Any, Any] | None,
) -> StructureComparisonResult:
    """Compare two codelists by their codes."""
    api_calls = 0

    # Fetch codelist A
    result_a = await client.browse_codelist(
        codelist_id=codelist_id_a,
        agency_id=agency,
        version=version_a,
        ctx=ctx,
    )
    api_calls += 1

    if "error" in result_a:
        error_node = StructureNode(
            node_id="error_a",
            structure_type="codelist",
            id=codelist_id_a,
            agency=agency,
            version=version_a,
            name=f"Error: {result_a['error']}",
            is_target=True,
        )
        return StructureComparisonResult(
            structure_a=error_node,
            structure_b=error_node,
            comparison_type="version_comparison"
            if codelist_id_a == codelist_id_b
            else "cross_structure",
            structure_type="codelist",
            summary=ComparisonSummary(),
            interpretation=[f"Error fetching codelist A: {result_a['error']}"],
            api_calls_made=api_calls,
            note="Comparison failed",
        )

    # Fetch codelist B
    result_b = await client.browse_codelist(
        codelist_id=codelist_id_b,
        agency_id=agency,
        version=version_b,
        ctx=ctx,
    )
    api_calls += 1

    if "error" in result_b:
        node_a = StructureNode(
            node_id="codelist_a",
            structure_type="codelist",
            id=result_a.get("codelist_id", codelist_id_a),
            agency=result_a.get("agency_id", agency),
            version=result_a.get("version", version_a),
            name=result_a.get("name", codelist_id_a),
            is_target=True,
        )
        error_node = StructureNode(
            node_id="error_b",
            structure_type="codelist",
            id=codelist_id_b,
            agency=agency,
            version=version_b,
            name=f"Error: {result_b['error']}",
            is_target=False,
        )
        return StructureComparisonResult(
            structure_a=node_a,
            structure_b=error_node,
            comparison_type="version_comparison"
            if codelist_id_a == codelist_id_b
            else "cross_structure",
            structure_type="codelist",
            summary=ComparisonSummary(),
            interpretation=[f"Error fetching codelist B: {result_b['error']}"],
            api_calls_made=api_calls,
            note="Comparison failed",
        )

    # Build structure nodes
    node_a = StructureNode(
        node_id="codelist_a",
        structure_type="codelist",
        id=result_a.get("codelist_id", codelist_id_a),
        agency=result_a.get("agency_id", agency),
        version=result_a.get("version", version_a),
        name=result_a.get("name", codelist_id_a),
        is_target=True,
    )

    node_b = StructureNode(
        node_id="codelist_b",
        structure_type="codelist",
        id=result_b.get("codelist_id", codelist_id_b),
        agency=result_b.get("agency_id", agency),
        version=result_b.get("version", version_b),
        name=result_b.get("name", codelist_id_b),
        is_target=False,
    )

    # Build code maps: {code_id: {name, description}}
    codes_a: dict[str, dict] = {c["id"]: c for c in result_a.get("codes", [])}
    codes_b: dict[str, dict] = {c["id"]: c for c in result_b.get("codes", [])}

    # Compare codes
    code_changes: list[CodeChange] = []
    all_code_ids = set(codes_a.keys()) | set(codes_b.keys())

    for code_id in sorted(all_code_ids):
        in_a = code_id in codes_a
        in_b = code_id in codes_b

        if in_a and in_b:
            name_a = codes_a[code_id].get("name", "")
            name_b = codes_b[code_id].get("name", "")
            if name_a != name_b:
                code_changes.append(
                    CodeChange(
                        code_id=code_id,
                        name_a=name_a,
                        name_b=name_b,
                        change_type="name_changed",
                    )
                )
            else:
                code_changes.append(
                    CodeChange(
                        code_id=code_id,
                        name_a=name_a,
                        name_b=name_b,
                        change_type="unchanged",
                    )
                )
        elif in_a:
            code_changes.append(
                CodeChange(
                    code_id=code_id,
                    name_a=codes_a[code_id].get("name", ""),
                    name_b=None,
                    change_type="removed",
                )
            )
        else:
            code_changes.append(
                CodeChange(
                    code_id=code_id,
                    name_a=None,
                    name_b=codes_b[code_id].get("name", ""),
                    change_type="added",
                )
            )

    # Build summary
    summary = ComparisonSummary(
        added=sum(1 for c in code_changes if c.change_type == "added"),
        removed=sum(1 for c in code_changes if c.change_type == "removed"),
        modified=sum(1 for c in code_changes if c.change_type == "name_changed"),
        unchanged=sum(1 for c in code_changes if c.change_type == "unchanged"),
    )
    summary.total_changes = summary.added + summary.removed + summary.modified

    # Build interpretation
    comparison_type = "version_comparison" if codelist_id_a == codelist_id_b else "cross_structure"
    interpretation: list[str] = []

    if comparison_type == "version_comparison":
        interpretation.append(
            f"**Comparing codelist {codelist_id_a}**: v{node_a.version} → v{node_b.version}"
        )
    else:
        interpretation.append(
            f"**Comparing codelists**: {codelist_id_a} v{node_a.version} vs {codelist_id_b} v{node_b.version}"
        )

    interpretation.append(f"Total codes: A has {len(codes_a)}, B has {len(codes_b)}")
    interpretation.append("")

    if summary.total_changes == 0:
        interpretation.append("✅ **No changes detected** - codelists have identical codes.")
    else:
        interpretation.append(f"📊 **Summary**: {summary.total_changes} change(s) detected")
        interpretation.append(f"   - ➕ Added codes: {summary.added}")
        interpretation.append(f"   - ➖ Removed codes: {summary.removed}")
        interpretation.append(f"   - 🔄 Name changed: {summary.modified}")
        interpretation.append(f"   - ✓ Unchanged: {summary.unchanged}")

    # Detail added codes (limit to 10)
    added_codes = [c for c in code_changes if c.change_type == "added"]
    if added_codes:
        interpretation.append("")
        interpretation.append("**➕ Added codes:**")
        for c in added_codes[:10]:
            interpretation.append(f"   - `{c.code_id}`: {c.name_b}")
        if len(added_codes) > 10:
            interpretation.append(f"   ... and {len(added_codes) - 10} more")

    # Detail removed codes (limit to 10)
    removed_codes = [c for c in code_changes if c.change_type == "removed"]
    if removed_codes:
        interpretation.append("")
        interpretation.append("**➖ Removed codes:**")
        for c in removed_codes[:10]:
            interpretation.append(f"   - `{c.code_id}`: {c.name_a}")
        if len(removed_codes) > 10:
            interpretation.append(f"   ... and {len(removed_codes) - 10} more")

    # Detail name changes (limit to 5)
    name_changed = [c for c in code_changes if c.change_type == "name_changed"]
    if name_changed:
        interpretation.append("")
        interpretation.append("**🔄 Name changes:**")
        for c in name_changed[:5]:
            interpretation.append(f'   - `{c.code_id}`: "{c.name_a}" → "{c.name_b}"')
        if len(name_changed) > 5:
            interpretation.append(f"   ... and {len(name_changed) - 5} more")

    # Generate diagram
    mermaid_diagram = None
    if show_diagram and summary.total_changes > 0:
        mermaid_diagram = _generate_codelist_diff_diagram(node_a, node_b, code_changes)

    return StructureComparisonResult(
        structure_a=node_a,
        structure_b=node_b,
        comparison_type=comparison_type,
        structure_type="codelist",
        code_changes=code_changes,
        summary=summary,
        mermaid_diff_diagram=mermaid_diagram,
        interpretation=interpretation,
        api_calls_made=api_calls,
        note=None,
    )


@mcp.tool(annotations=_READ_ONLY_QUERY)
async def compare_structures(
    structure_type: str,
    structure_id_a: str,
    structure_id_b: str | None = None,
    version_a: str = "latest",
    version_b: str = "latest",
    agency_id: str | None = None,
    show_diagram: bool = True,
    endpoint: str | None = None,
    ctx: Context[Any, Any] | None = None,
) -> StructureComparisonResult:
    """
    Compare two structures, or two versions of one.

    Args:
        structure_type: codelist (compares codes), datastructure (dsd), dataflow
            or conceptscheme (compare references)
        structure_id_a, version_a: The first structure
        structure_id_b, version_b: The second; the id defaults to the first's
        agency_id: Owning agency
        show_diagram: Include a Mermaid diff
        endpoint: Provider key for this call; default: the server's

    Returns:
        What was added, removed, renamed or changed
    """
    client, ep_key = await _resolve_client(ctx, endpoint)
    agency = agency_id or client.agency_id

    # If structure_id_b is not provided, compare versions of the same structure
    if structure_id_b is None:
        structure_id_b = structure_id_a
        comparison_type = "version_comparison"
    else:
        comparison_type = "cross_structure"

    if ctx:
        if comparison_type == "version_comparison":
            await ctx.info(f"Comparing {structure_type}/{structure_id_a} v{version_a} vs v{version_b}...")
        else:
            await ctx.info(f"Comparing {structure_type}/{structure_id_a} vs {structure_id_b}...")

    # Dispatch to specialized comparison based on structure type
    if structure_type.lower() == "codelist":
        return await _compare_codelists(
            client=client,
            codelist_id_a=structure_id_a,
            codelist_id_b=structure_id_b,
            version_a=version_a,
            version_b=version_b,
            agency=agency,
            show_diagram=show_diagram,
            ctx=ctx,
        )

    # For other structure types, use reference-based comparison (existing logic)

    api_calls = 0

    # Fetch structure A with children
    result_a = await client.get_structure_references(
        structure_type=structure_type,
        structure_id=structure_id_a,
        agency_id=agency,
        version=version_a,
        direction="children",
        ctx=ctx,
    )
    api_calls += 1

    if "error" in result_a:
        error_node = StructureNode(
            node_id="error_a",
            structure_type=structure_type,
            id=structure_id_a,
            agency=agency,
            version=version_a,
            name=f"Error: {result_a['error']}",
            is_target=True,
        )
        interpretation = [f"Error fetching structure A: {result_a['error']}"]
        if structure_type.lower() == "dataflow":
            hint = _maybe_mismatch_hint(ctx, ep_key, structure_id_a, str(result_a["error"]))
            if hint:
                interpretation.append(hint)
        return StructureComparisonResult(
            structure_a=error_node,
            structure_b=error_node,
            comparison_type=comparison_type,
            changes=[],
            summary=ComparisonSummary(),
            mermaid_diff_diagram=None,
            interpretation=interpretation,
            api_calls_made=api_calls,
            note="Comparison failed due to error fetching first structure",
        )

    # Fetch structure B with children
    result_b = await client.get_structure_references(
        structure_type=structure_type,
        structure_id=structure_id_b,
        agency_id=agency,
        version=version_b,
        direction="children",
        ctx=ctx,
    )
    api_calls += 1

    if "error" in result_b:
        target_a = result_a.get("target", {})
        node_a = StructureNode(
            node_id=f"{structure_type}_{structure_id_a}".replace("-", "_").replace(".", "_"),
            structure_type=target_a.get("type", structure_type),
            id=target_a.get("id", structure_id_a),
            agency=target_a.get("agency", agency),
            version=target_a.get("version", version_a),
            name=target_a.get("name", structure_id_a),
            is_target=True,
        )
        error_node = StructureNode(
            node_id="error_b",
            structure_type=structure_type,
            id=structure_id_b,
            agency=agency,
            version=version_b,
            name=f"Error: {result_b['error']}",
            is_target=False,
        )
        interpretation = [f"Error fetching structure B: {result_b['error']}"]
        if structure_type.lower() == "dataflow":
            hint = _maybe_mismatch_hint(ctx, ep_key, structure_id_b, str(result_b["error"]))
            if hint:
                interpretation.append(hint)
        return StructureComparisonResult(
            structure_a=node_a,
            structure_b=error_node,
            comparison_type=comparison_type,
            changes=[],
            summary=ComparisonSummary(),
            mermaid_diff_diagram=None,
            interpretation=interpretation,
            api_calls_made=api_calls,
            note="Comparison failed due to error fetching second structure",
        )

    # Build structure nodes
    target_a = result_a.get("target", {})
    target_b = result_b.get("target", {})

    node_a = StructureNode(
        node_id=f"{structure_type}_{structure_id_a}_a".replace("-", "_").replace(".", "_"),
        structure_type=target_a.get("type", structure_type),
        id=target_a.get("id", structure_id_a),
        agency=target_a.get("agency", agency),
        version=target_a.get("version", version_a),
        name=target_a.get("name", structure_id_a),
        is_target=True,
    )

    node_b = StructureNode(
        node_id=f"{structure_type}_{structure_id_b}_b".replace("-", "_").replace(".", "_"),
        structure_type=target_b.get("type", structure_type),
        id=target_b.get("id", structure_id_b),
        agency=target_b.get("agency", agency),
        version=target_b.get("version", version_b),
        name=target_b.get("name", structure_id_b),
        is_target=False,
    )

    # Build reference maps: {(type, id): version}
    children_a = result_a.get("children", [])
    children_b = result_b.get("children", [])

    refs_a: dict[tuple[str, str], dict] = {}
    for child in children_a:
        key = (child["type"], child["id"])
        refs_a[key] = child

    refs_b: dict[tuple[str, str], dict] = {}
    for child in children_b:
        key = (child["type"], child["id"])
        refs_b[key] = child

    # Compare references
    changes: list[ReferenceChange] = []
    all_keys = set(refs_a.keys()) | set(refs_b.keys())

    for key in sorted(all_keys):
        struct_type, struct_id = key
        in_a = key in refs_a
        in_b = key in refs_b

        if in_a and in_b:
            # Both have it - check if version changed
            ver_a = refs_a[key].get("version", "1.0")
            ver_b = refs_b[key].get("version", "1.0")
            name = refs_b[key].get("name", struct_id)

            if ver_a != ver_b:
                changes.append(
                    ReferenceChange(
                        structure_type=struct_type,
                        id=struct_id,
                        name=name,
                        version_a=ver_a,
                        version_b=ver_b,
                        change_type="version_changed",
                    )
                )
            else:
                changes.append(
                    ReferenceChange(
                        structure_type=struct_type,
                        id=struct_id,
                        name=name,
                        version_a=ver_a,
                        version_b=ver_b,
                        change_type="unchanged",
                    )
                )
        elif in_a and not in_b:
            # Removed in B
            ver_a = refs_a[key].get("version", "1.0")
            name = refs_a[key].get("name", struct_id)
            changes.append(
                ReferenceChange(
                    structure_type=struct_type,
                    id=struct_id,
                    name=name,
                    version_a=ver_a,
                    version_b=None,
                    change_type="removed",
                )
            )
        else:
            # Added in B
            ver_b = refs_b[key].get("version", "1.0")
            name = refs_b[key].get("name", struct_id)
            changes.append(
                ReferenceChange(
                    structure_type=struct_type,
                    id=struct_id,
                    name=name,
                    version_a=None,
                    version_b=ver_b,
                    change_type="added",
                )
            )

    # Build summary
    summary = ComparisonSummary(
        added=sum(1 for c in changes if c.change_type == "added"),
        removed=sum(1 for c in changes if c.change_type == "removed"),
        modified=sum(1 for c in changes if c.change_type == "version_changed"),
        unchanged=sum(1 for c in changes if c.change_type == "unchanged"),
    )
    summary.total_changes = summary.added + summary.removed + summary.modified

    # Build interpretation
    interpretation: list[str] = []

    if comparison_type == "version_comparison":
        interpretation.append(
            f"**Comparing {structure_type} {structure_id_a}**: v{node_a.version} → v{node_b.version}"
        )
    else:
        interpretation.append(
            f"**Comparing**: {structure_id_a} v{node_a.version} vs {structure_id_b} v{node_b.version}"
        )

    interpretation.append("")

    if summary.total_changes == 0:
        interpretation.append("✅ **No changes detected** - structures have identical references.")
    else:
        interpretation.append(f"📊 **Summary**: {summary.total_changes} change(s) detected")
        interpretation.append(f"   - ➕ Added: {summary.added}")
        interpretation.append(f"   - ➖ Removed: {summary.removed}")
        interpretation.append(f"   - 🔄 Version changed: {summary.modified}")
        interpretation.append(f"   - ✓ Unchanged: {summary.unchanged}")

    # Detail the changes
    if summary.added > 0:
        interpretation.append("")
        interpretation.append("**➕ Added references:**")
        for c in changes:
            if c.change_type == "added":
                interpretation.append(f"   - {c.structure_type}: **{c.id}** v{c.version_b}")

    if summary.removed > 0:
        interpretation.append("")
        interpretation.append("**➖ Removed references:**")
        for c in changes:
            if c.change_type == "removed":
                interpretation.append(f"   - {c.structure_type}: **{c.id}** v{c.version_a}")

    if summary.version_changed > 0:
        interpretation.append("")
        interpretation.append("**🔄 Version changes:**")
        for c in changes:
            if c.change_type == "version_changed":
                interpretation.append(
                    f"   - {c.structure_type}: **{c.id}** v{c.version_a} → v{c.version_b}"
                )

    # Generate diff diagram
    mermaid_diff_diagram = None
    if show_diagram and summary.total_changes > 0:
        mermaid_diff_diagram = _generate_diff_diagram(node_a, node_b, changes)

    return StructureComparisonResult(
        structure_a=node_a,
        structure_b=node_b,
        comparison_type=comparison_type,
        structure_type=structure_type,
        reference_changes=changes,
        summary=summary,
        mermaid_diff_diagram=mermaid_diff_diagram,
        interpretation=interpretation,
        api_calls_made=api_calls,
        note=None,
    )


# =============================================================================
# Endpoint Management Tools
# =============================================================================


@mcp.tool(annotations=_READ_ONLY_QUERY)
async def get_current_endpoint(ctx: Context[Any, Any] | None = None) -> EndpointInfo:
    """
    Name the server's default provider, used when a call omits endpoint.

    Returns:
        Its key, name, URL and agency
    """
    app_ctx = get_app_context(ctx)

    if app_ctx is not None:
        endpoint_info = app_ctx.get_endpoint_info()
        return EndpointInfo(
            key=endpoint_info.get("key"),
            name=endpoint_info.get("name", "Unknown"),
            base_url=endpoint_info.get("base_url", ""),
            agency_id=endpoint_info.get("agency_id", ""),
            description=endpoint_info.get("description", ""),
            status="Active",
            is_current=True,
        )

    # Fallback to global config
    from config import get_current_config

    current = get_current_config()

    return EndpointInfo(
        key=None,
        name=current["name"],
        base_url=current["base_url"],
        agency_id=current["agency_id"],
        description=current["description"],
        status=current.get("status", "Active"),
        is_current=True,
    )


@mcp.tool(annotations=_READ_ONLY_QUERY)
async def list_available_endpoints(ctx: Context[Any, Any] | None = None) -> EndpointListResult:
    """
    List the statistical providers this server can query.

    Returns:
        Each provider's key, for the endpoint argument, with its name and URL
    """
    from config import SDMX_ENDPOINTS

    app_ctx = get_app_context(ctx)
    current_key = None

    if app_ctx is not None:
        current_key = app_ctx.state.default_endpoint_key
    else:
        # Fallback to global config
        from config import get_current_config

        current_config = get_current_config()
        for key, cfg in SDMX_ENDPOINTS.items():
            if cfg["base_url"] == current_config["base_url"]:
                current_key = key
                break

    # Build endpoint list
    endpoints = []
    for key, cfg in SDMX_ENDPOINTS.items():
        endpoints.append(
            EndpointInfo(
                key=key,
                name=cfg["name"],
                base_url=cfg["base_url"],
                agency_id=cfg["agency_id"],
                description=cfg["description"],
                status=cfg.get("status", "Available"),
                is_current=(key == current_key),
            )
        )

    return EndpointListResult(
        current=current_key or "custom",
        endpoints=endpoints,
        note=(
            "Endpoints are selected per-call. Pass endpoint='<KEY>' to any "
            "endpoint-scoped tool to target a provider other than the server "
            "default. The server default is set once at startup from the "
            "SDMX_ENDPOINT env var and is not mutable at runtime."
        ),
    )

# =============================================================================
# Code mode (experimental; registered only when SDMX_CODE_MODE=1)
# =============================================================================

# Every query tool, callable from run_sdmx_script as `sdmx.<name>`.
CODE_MODE_TOOLS = {
    fn.__name__: fn
    for fn in (
        list_dataflows,
        get_dataflow_structure,
        get_codelist,
        get_dimension_codes,
        get_code_usage,
        check_time_availability,
        find_code_usage_across_dataflows,
        compare_dataflow_dimensions,
        get_data_availability,
        validate_query,
        build_key,
        build_data_url,
        probe_data_url,
        get_observations,
        suggest_nonempty_queries,
        get_reference_metadata,
        get_metadata_attribute,
        get_structure_diagram,
        compare_structures,
        get_current_endpoint,
        list_available_endpoints,
    )
}


@mcp.tool(annotations=_READ_ONLY_QUERY)
async def find_data(
    query: str | list[str],
    limit: int | None = None,
    endpoint: str | None = None,
    ctx: Context[Any, Any] | None = None,
) -> FindDataResult:
    """
    Search datasets by topic. Start here.

    The best matches come with the codes that have data in each dimension and
    the period covered: enough to call get_observations.

    Args:
        query: Topic, without place or date; a list to search several at once
        limit: Matches to show; default: the good ones
        endpoint: Provider key; default: the server's
    """
    from tools.find_data import FIGURES_HINT
    from tools.find_data import find_data as find_data_impl

    client, ep_key = await _resolve_client(ctx, endpoint)
    result = await find_data_impl(client, query, limit)
    if not _is_listed(ctx, "get_observations"):
        result["next"] = result["next"].replace(FIGURES_HINT, "")
    for flow in result["dataflows"]:
        _register_dataflow_if_possible(ctx, ep_key, flow["id"].split(",")[-1])
    return FindDataResult(**result)


@mcp.tool(annotations=_READ_ONLY_QUERY)
async def describe_data(
    dataflow_id: str,
    dimension: str | None = None,
    search: str | None = None,
    endpoint: str | None = None,
    ctx: Context[Any, Any] | None = None,
) -> DescribeDataResult:
    """
    Get more on one dataset: code names, attributes, description.

    Args:
        dataflow_id: The dataflow, as find_data gives it
        dimension: Only this dimension, with its full code list
        search: Words to narrow that code list; several with ";": "fiji; samoa"
        endpoint: Provider key; default: the server's
    """
    from tools.find_data import METHODOLOGY_HINT
    from tools.find_data import describe_data as describe_data_impl

    client, ep_key = await _resolve_client(ctx, endpoint)
    result = await describe_data_impl(client, dataflow_id, dimension, search)
    if result.get("next") and not _is_listed(ctx, "more_tools"):
        result["next"] = result["next"].replace(METHODOLOGY_HINT, "").strip() or None
    if str(result.get("next")).startswith("Error"):
        hint = _maybe_mismatch_hint(ctx, ep_key, dataflow_id, result["next"])
        if hint:
            result["next"] += " " + hint
    return DescribeDataResult(**result)


@mcp.tool(annotations=_READ_ONLY_QUERY)
async def more_tools(
    name: str | None = None,
    arguments: dict[str, Any] | None = None,
    ctx: Context[Any, Any] | None = None,
) -> dict[str, Any]:
    """
    Reach the other tools: checked data URLs for charts and downloads, nearby
    queries with data, methodology and source metadata, code usage across
    datasets, structure diagrams and comparisons, codelists.

    Args:
        name: Omit to list the tools; give one to see its arguments
        arguments: Give these too to run the tool

    Returns:
        The list, the tool's description, or its result
    """
    hidden = {n: fn for n, fn in CODE_MODE_TOOLS.items() if n not in CORE_TOOLS}
    if name is None:
        return {
            "tools": {n: (inspect.getdoc(fn) or "").split("\n")[0] for n, fn in hidden.items()}
        }
    if name not in CODE_MODE_TOOLS:
        return {"error": "Error: no tool named " + name + ".", "tools": sorted(hidden)}
    tool = next(t for t in await mcp.list_tools() if t.name == name)
    described = {"name": name, "description": tool.description, "arguments": tool.input_schema}
    if arguments is None:
        return described
    try:
        # bind_tool returns the tool's result as plain JSON-ready data.
        return {"result": await bind_tool(CODE_MODE_TOOLS[name], ctx)(**arguments)}
    except (TypeError, ValueError) as exc:
        return {"error": "Error: " + str(exc), **described}


if code_mode_enabled():

    @mcp.tool(
        annotations=_READ_ONLY_QUERY,
        description=(
            "Run a short sandboxed Python script that calls this gateway's query tools as "
            "async functions and returns one combined result. Use it to chain dependent "
            "steps (structure -> codes -> URL -> probe) or fan out independent ones with "
            "asyncio.gather in a single call, instead of one tool call per step.\n\n"
            + render_api({name: bind_tool(fn, None) for name, fn in CODE_MODE_TOOLS.items()})
        ),
    )
    async def run_sdmx_script(
        code: Annotated[
            str,
            Field(description="Python source; its last expression is the returned result."),
        ],
        ctx: Context[Any, Any] | None = None,
    ) -> CodeModeResult:
        app_ctx = get_app_context(ctx)
        runner = app_ctx.code_mode if app_ctx is not None else None
        if runner is None:
            return CodeModeResult(
                status="error",
                error="Code mode runner is not running: the server lifespan did not start it.",
                duration_ms=0.0,
                next_step="Error: code mode is unavailable on this server; use the individual tools.",
            )
        functions = {name: bind_tool(fn, ctx) for name, fn in CODE_MODE_TOOLS.items()}
        return await runner.run(code, functions)

    if code_mode_only():
        # The query tools stay callable inside the sandbox as sdmx.<name>; only
        # their separate listings go, which is where most tools/list tokens are.
        for _name in (*CODE_MODE_TOOLS, *CORE_ONLY):
            mcp.remove_tool(_name)


# =============================================================================
# Resources
# =============================================================================


@mcp.resource("sdmx://agencies")
def agencies_list():
    """List of well-known SDMX data agencies and their endpoints."""
    return list_known_agencies()


@mcp.resource("sdmx://agency/{agency_id}/info")
def agency_info(agency_id: str):
    """Get information about a specific SDMX data agency."""
    return get_agency_info(agency_id)


@mcp.resource("sdmx://formats/guide")
def formats_guide():
    """Guide to SDMX data formats and their use cases."""
    return get_sdmx_format_guide()


@mcp.resource("sdmx://syntax/guide")
def syntax_guide():
    """Guide to SDMX query syntax and key construction."""
    return get_sdmx_query_syntax_guide()


# =============================================================================
# Prompts
# =============================================================================


@mcp.prompt()
def discovery_guide(query_description: str):
    """
    Guide for discovering SDMX data step-by-step.

    Provides a structured approach to finding and accessing SDMX statistical data.
    """
    return sdmx_discovery_guide(query_description)


@mcp.prompt()
def troubleshooting_guide(error_type: str, error_details: str = ""):
    """
    Troubleshooting guide for common SDMX issues.
    """
    return sdmx_troubleshooting_guide(error_type, error_details)


@mcp.prompt()
def best_practices(use_case: str):
    """
    Best practices guide for different SDMX use cases.
    Available use cases: research, dashboard, automation
    """
    return sdmx_best_practices(use_case)


@mcp.prompt()
def query_builder(dataflow_info: dict[str, str], user_requirements: str):
    """
    Interactive query builder prompt based on dataflow structure.
    """
    return sdmx_query_builder(dataflow_info, user_requirements)


# =============================================================================
# Server Entry Point
# =============================================================================


def _configure_http_logging(level: int) -> None:
    """One plain line per record: INFO and below to stdout, WARNING and above to stderr.

    Container platforms (Railway among them) label every stderr line an error,
    and the SDK's console handler wraps long records over several lines. The
    STDIO transport keeps everything on stderr, since stdout carries JSON-RPC.
    """
    formatter = logging.Formatter("%(levelname)s %(name)s: %(message)s")
    to_stdout = logging.StreamHandler(sys.stdout)
    to_stdout.addFilter(lambda record: record.levelno < logging.WARNING)
    to_stderr = logging.StreamHandler(sys.stderr)
    to_stderr.setLevel(logging.WARNING)
    root = logging.getLogger()
    root.handlers[:] = []
    for handler in (to_stdout, to_stderr):
        handler.setFormatter(formatter)
        root.addHandler(handler)
    root.setLevel(level)


def main():
    """Main entry point for the SDMX MCP Gateway server."""
    parser = argparse.ArgumentParser(
        description="SDMX MCP Gateway - Progressive discovery tools for SDMX statistical data"
    )
    parser.add_argument(
        "--transport",
        "-t",
        choices=["stdio", "http", "streamable-http"],
        default="stdio",
        help="Transport type (default: stdio)",
    )
    parser.add_argument(
        "--host",
        default=os.environ.get("HOST", "0.0.0.0"),
        help="Host for HTTP transport (default: HOST env or 0.0.0.0)",
    )
    parser.add_argument(
        "--port",
        "-p",
        type=int,
        default=int(os.environ.get("PORT", "8000")),
        help="Port for HTTP transport (default: PORT env or 8000)",
    )
    parser.add_argument(
        "--stateless",
        action="store_true",
        help="Run in stateless mode (for HTTP transport)",
    )
    parser.add_argument(
        "--json-response",
        action="store_true",
        help="Use JSON responses instead of SSE (for HTTP transport)",
    )
    parser.add_argument(
        "--debug",
        action="store_true",
        help="Enable debug logging",
    )

    args = parser.parse_args()
    level = logging.DEBUG if args.debug else logging.INFO

    if args.transport == "stdio":
        # No startup logging: stdout carries JSON-RPC, and early stderr writes
        # interfere with MCP Inspector. Logs stay on the SDK's stderr handler.
        configure_usage_log(sys.stderr)
        logging.getLogger().setLevel(level)
        mcp.run(transport="stdio")
        return

    import uvicorn

    _configure_http_logging(level)
    configure_usage_log(sys.stdout)
    logger.info("HTTP server listening on %s:%d", args.host, args.port)
    app = mcp.streamable_http_app(
        stateless_http=args.stateless,
        json_response=args.json_response,
        transport_security=_TRANSPORT_SECURITY,
        host=args.host,
    )
    # log_config=None: uvicorn's loggers propagate to the handlers above instead
    # of its own, which would put its INFO lines on stderr.
    uvicorn.run(app, host=args.host, port=args.port, log_config=None,
                log_level=logging.getLevelName(level).lower())


if __name__ == "__main__":
    main()
