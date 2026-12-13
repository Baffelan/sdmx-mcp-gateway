"""
Enhanced SDMX MCP tools with progressive discovery capabilities.

These tools implement a layered approach to SDMX metadata discovery,
allowing LLMs to efficiently explore data without overwhelming context windows.

Updated to support multi-user deployments:
- All functions now accept a `client` parameter
- No global state - client is provided per-request by the caller
"""

from __future__ import annotations

import logging
import os
import sys
import xml.etree.ElementTree as ET
from typing import TYPE_CHECKING, Any
from urllib.parse import quote, urlencode

# Add parent directory to path for imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from sdmx_progressive_client import SDMXProgressiveClient
from ttl_cache import CACHE_TTL_S
from utils import (
    SDMX_NAMESPACES,
    filter_dataflows_by_keywords,
    validate_dataflow_id,
    validate_period,
    validate_sdmx_key,
)

if TYPE_CHECKING:
    from mcp.server.mcpserver import Context

logger = logging.getLogger(__name__)


def _dataflow_cache_status_note(client: SDMXProgressiveClient) -> str:
    """Describe how the client's last discover_dataflows() call was served.

    Reads getattr() with defaults rather than the attributes directly: a
    mock client, or a client whose discover_dataflows() was replaced
    wholesale in a test, never sets them, and the sensible default for that
    case is "freshly fetched" rather than raising.
    """
    from_cache = getattr(client, "last_dataflow_cache_hit", False)
    if not from_cache:
        return "Freshly fetched from the provider."
    age_s = getattr(client, "last_dataflow_cache_age_s", None)
    if age_s is None:
        return "Served from cache."
    return f"Served from cache (age: {int(age_s)}s, TTL {CACHE_TTL_S:.0f}s)."


async def data_flow_ref(
    client: SDMXProgressiveClient,
    dataflow_id: str,
    agency_id: str | None = None,
    ctx: Context[Any, Any] | None = None,
) -> str:
    """The flow reference a data URL carries: ``OWNER,FLOW``, without a version.

    The owner is the agency the provider reports for the dataflow, looked up
    from the (cached) dataflow overview, which retries under the "all" wildcard
    when `agency_id` is wrong or a sub-agency was left out (OECD.CFE.EDS,
    CH1.AHBB, IMF flows on NBB). Downstream tools such as .Stat Data Explorer
    links need the owner, and a bare flow cannot give it back. Every provider
    the gateway serves accepts this form on /data/ and /availableconstraint/
    (verified 2026-12-13); a version is left out because stats.swiss rejects
    "latest" in it. If the lookup fails the bare flow is returned: providers
    resolve it, whereas a guessed agency could point at nothing.
    """
    if "," in dataflow_id:
        return dataflow_id
    try:
        owner = await client.resolve_dataflow_agency(
            dataflow_id, agency_id or client.agency_id, ctx=ctx
        )
    except Exception as exc:
        logger.info("could not resolve the owner of %s: %s", dataflow_id, exc)
        return dataflow_id
    return owner + "," + dataflow_id if isinstance(owner, str) and owner else dataflow_id


def structure_url(
    client: SDMXProgressiveClient, agency: str, dataflow_id: str, version: str = "latest"
) -> str | None:
    """
    Full-structure URL (``references=all``) for a dataflow on the client's provider.

    This is the one URL a downstream SDMX-ML parser needs to load the dataflow,
    its DSD and every codelist in a single request (SDMXerWizard's ``load_schema``
    takes it verbatim). Returns ``None`` when the client carries no ``base_url``,
    so callers never fail merely because the field cannot be built.
    """
    base_url = getattr(client, "base_url", None)
    if not isinstance(base_url, str) or not base_url:
        return None
    return (
        base_url.rstrip("/")
        + "/dataflow/"
        + agency
        + "/"
        + dataflow_id
        + "/"
        + version
        + "?references=all"
    )


async def list_dataflows(
    client: SDMXProgressiveClient,
    keywords: list[str] | None = None,
    agency_id: str | None = None,
    limit: int = 10,
    offset: int = 0,
    ctx: Context[Any, Any] | None = None,
    fresh: bool = False,
) -> dict[str, Any]:
    """
    Step 1: Discover available dataflows with minimal metadata.

    This provides a high-level overview without overwhelming detail.
    Use this to identify dataflows of interest before drilling down.

    Args:
        client: SDMX client instance (from the gateway pool)
        keywords: Optional list of keywords to filter dataflows
        agency_id: The agency to query (uses client default if not specified)
        limit: Number of results to return (default: 10)
        offset: Number of results to skip for pagination (default: 0)
        ctx: MCP context for progress reporting
        fresh: Bypass the module-level dataflow listing cache and force a
            live re-fetch. The fetched result still refreshes the cache for
            other callers. Use this for liveness checks, where a cached
            answer would hide a provider that is actually unreachable.
    """
    try:
        agency_id = agency_id or client.agency_id

        if ctx:
            await ctx.info("Discovering dataflows (overview mode)...")

        all_dataflows = await client.discover_dataflows(
            agency_id=agency_id,
            references="none",
            ctx=ctx,
            fresh=fresh,
        )

        # Filter by keywords if provided
        if keywords:
            filtered_dataflows = filter_dataflows_by_keywords(all_dataflows, keywords)
        else:
            filtered_dataflows = all_dataflows

        # Apply pagination
        total_count = len(filtered_dataflows)
        start_idx = offset
        end_idx = min(offset + limit, total_count)
        dataflows = filtered_dataflows[start_idx:end_idx]

        # Create lightweight summaries
        summaries: list[dict[str, Any]] = []
        for df in dataflows:
            desc = str(df.get("description", ""))
            if len(desc) > 100:
                desc = desc[:100] + "..."
            df_id = str(df.get("id", ""))
            df_agency = str(df.get("agency", "")) or str(agency_id)
            summaries.append(
                {
                    "id": df_id,
                    "agency": str(df.get("agency", "")),
                    "name": str(df.get("name", "")),
                    "description": desc,
                    "structure_url": structure_url(client, df_agency, df_id),
                }
            )

        # Calculate pagination info
        has_more = end_idx < total_count
        next_offset = end_idx if has_more else None

        result: dict[str, Any] = {
            "discovery_level": "overview",
            "agency_id": agency_id,
            "total_found": total_count,
            "showing": len(summaries),
            "offset": offset,
            "limit": limit,
            "keywords": keywords,
            "dataflows": summaries,
            "pagination": {
                "has_more": has_more,
                "next_offset": next_offset,
                "total_pages": (total_count + limit - 1) // limit if limit > 0 else 0,
                "current_page": (offset // limit) + 1 if limit > 0 else 1,
            },
        }

        # Add filtering information if keywords were used
        if keywords:
            result["filter_info"] = {
                "keywords_used": keywords,
                "total_before_filter": len(all_dataflows),
                "total_after_filter": total_count,
                "filter_reduced_by": len(all_dataflows) - total_count,
            }
            result["total_before_filtering"] = len(all_dataflows)
            result["filtering_info"] = (
                f"Found {total_count} dataflows matching keywords out of {len(all_dataflows)} total"
            )

        # Add navigation hints
        if has_more:
            result["next_step"] = (
                "To see more dataflows, call list_dataflows with offset="
                + str(next_offset) + ". "
                "Or explore a dataflow with get_dataflow_structure(). "
                "To discover all dataflows for a country or code, use "
                "find_code_usage_across_dataflows(code, dimension_id)."
            )
        else:
            result["next_step"] = (
                "Use get_dataflow_structure() to explore a specific dataflow's dimensions. "
                "To discover all dataflows for a country or code, use "
                "find_code_usage_across_dataflows(code, dimension_id)."
            )

        # Cache status goes first so a caller can't miss it: a consumer must
        # be able to tell a fresh listing from a cached one without guessing.
        result["next_step"] = _dataflow_cache_status_note(client) + " " + result["next_step"]

        return result

    except Exception as e:
        logger.exception("Failed to discover dataflows")
        return {"error": str(e), "discovery_level": "overview", "dataflows": []}


def _extract_dict(obj: Any) -> dict[str, Any]:
    """Safely extract a dict from an object that might have to_dict() or already be a dict."""
    if isinstance(obj, dict):
        return obj
    if hasattr(obj, "to_dict") and callable(getattr(obj, "to_dict", None)):
        result = obj.to_dict()
        if isinstance(result, dict):
            return result
    return {}


async def get_dataflow_structure(
    client: SDMXProgressiveClient,
    dataflow_id: str,
    agency_id: str | None = None,
    ctx: Context[Any, Any] | None = None,
) -> dict[str, Any]:
    """
    Step 2: Get the structure of a specific dataflow.

    Returns dimension names and their positions, but NOT all the codes.
    This is much smaller than getting full structure details.

    Args:
        client: SDMX client instance (from the gateway pool)
        dataflow_id: The dataflow ID to get structure for
        agency_id: The agency that owns the dataflow
        ctx: MCP context for progress reporting
    """
    try:
        agency_id = agency_id or client.agency_id

        # Validate input
        if not validate_dataflow_id(dataflow_id):
            return {
                "error": f"Invalid dataflow_id format: {dataflow_id}",
                "hint": "Dataflow IDs should contain only letters, numbers, and underscores",
            }

        if ctx:
            await ctx.info(f"Getting structure for dataflow: {dataflow_id}")

        # Get structure summary using correct method
        structure = await client.get_structure_summary(
            dataflow_id=dataflow_id,
            agency_id=agency_id,
            ctx=ctx,
        )

        if not structure:
            return {
                "error": f"No structure found for dataflow: {dataflow_id}",
                "hint": "Use list_dataflows() to discover available dataflows",
            }

        # Extract dimension overview from DataStructureSummary
        dimensions_summary: list[dict[str, Any]] = []
        structure_dict = _extract_dict(structure)
        dims = structure_dict.get("dimensions", [])

        for dim in dims:
            dim_dict = _extract_dict(dim)
            # Extract codelist reference if available
            codelist_ref = dim_dict.get("codelist_ref")
            codelist_str = None
            if codelist_ref:
                cl_id = codelist_ref.get("id", "")
                cl_agency = codelist_ref.get("agency", agency_id)
                cl_version = codelist_ref.get("version", "1.0")
                codelist_str = f"{cl_agency}:{cl_id}({cl_version})"

            dimensions_summary.append(
                {
                    "id": dim_dict.get("id", ""),
                    "name": dim_dict.get("concept", dim_dict.get("id", "")),
                    "position": dim_dict.get("position", 0),
                    "type": dim_dict.get("type", "Dimension"),
                    "codelist": codelist_str,
                    "codelist_ref": codelist_ref,
                }
            )

        # Get dataflow name from overview. The overview also names the agency
        # that owns the dataflow, which differs from the one asked for on
        # providers that publish under sub-agencies (OECD.SDD.TPS, CH1.AHBB):
        # report that one, since callers reuse it for data and metadata URLs.
        dataflow_name = ""
        try:
            overview = await client.get_dataflow_overview(
                dataflow_id=dataflow_id,
                agency_id=agency_id,
                ctx=ctx,
            )
            if hasattr(overview, "name"):
                dataflow_name = overview.name
            if isinstance(getattr(overview, "agency", None), str) and overview.agency:
                agency_id = overview.agency
        except Exception:
            pass

        # Extract attributes
        attributes = structure_dict.get("attributes", [])

        # Build key template and example
        key_family = structure_dict.get("key_family", [])
        key_template = ".".join([f"{{{dim}}}" for dim in key_family])
        key_example = ".".join(["*" for dim in key_family])

        return {
            "discovery_level": "structure",
            "dataflow_id": dataflow_id,
            "agency_id": agency_id,
            "dataflow_name": dataflow_name,
            "structure_url": structure_url(client, str(agency_id), dataflow_id),
            "total_dimensions": len(dimensions_summary),
            "structure": {
                "id": structure_dict.get("id", ""),
                "agency": structure_dict.get("agency", agency_id),
                "version": structure_dict.get("version", "latest"),
                "key_template": key_template,
                "key_example": key_example,
                "dimensions": dimensions_summary,
                "attributes": attributes,
                "measure": structure_dict.get("primary_measure"),
            },
            "next_steps": [
                "Use get_dimension_codes(dataflow_id, dimension_id) to see codes for a specific dimension",
                "Use get_data_availability(dataflow_id) to check what data exists",
                "Use compare_dataflow_dimensions(df_a, df_b) to check how this dataflow relates to another (shared dimensions, code overlap, join columns)",
                "Use build_data_url(dataflow_id, filters) to construct a data query URL",
            ],
        }

    except Exception as e:
        logger.exception("Failed to get structure for %s", dataflow_id)
        return {"error": str(e), "dataflow_id": dataflow_id}


async def get_dimension_codes(
    client: SDMXProgressiveClient,
    dataflow_id: str,
    dimension_id: str,
    agency_id: str | None = None,
    limit: int = 50,
    offset: int = 0,
    ctx: Context[Any, Any] | None = None,
) -> dict[str, Any]:
    """
    Step 3: Get codes for a specific dimension.

    Returns paginated codes for one dimension at a time.

    Args:
        client: SDMX client instance (from the gateway pool)
        dataflow_id: The dataflow containing the dimension
        dimension_id: The dimension to get codes for
        agency_id: The agency that owns the dataflow
        limit: Number of codes to return
        offset: Starting position for pagination
        ctx: MCP context for progress reporting
    """
    try:
        agency_id = agency_id or client.agency_id

        if ctx:
            await ctx.info(f"Getting codes for dimension: {dimension_id}")

        codes_result = await client.get_dimension_codes(
            dataflow_id=dataflow_id,
            dimension_id=dimension_id,
            agency_id=agency_id,
            ctx=ctx,
        )

        if not codes_result or "codes" not in codes_result:
            return {
                "error": f"No codes found for dimension: {dimension_id}",
                "hint": "Use get_dataflow_structure() to see available dimensions",
            }

        codes = codes_result.get("codes", [])
        if not isinstance(codes, list):
            codes = []

        # Apply pagination
        total_count = len(codes)
        start_idx = offset
        end_idx = min(offset + limit, total_count)
        paginated_codes = codes[start_idx:end_idx]

        has_more = end_idx < total_count
        next_offset = end_idx if has_more else None

        return {
            "discovery_level": "codes",
            "dataflow_id": dataflow_id,
            "dimension_id": dimension_id,
            "total_codes": total_count,
            "showing": len(paginated_codes),
            "offset": offset,
            "limit": limit,
            "codes": paginated_codes,
            "pagination": {"has_more": has_more, "next_offset": next_offset},
            "next_step": "Use get_data_availability() to check data existence for specific code combinations",
        }

    except Exception as e:
        logger.exception("Failed to get codes for %s", dimension_id)
        return {"error": str(e), "dimension_id": dimension_id}


async def get_data_availability(
    client: SDMXProgressiveClient,
    dataflow_id: str,
    filters: dict[str, str] | None = None,
    agency_id: str | None = None,
    ctx: Context[Any, Any] | None = None,
) -> dict[str, Any]:
    """
    Step 4: Check data availability before querying.

    This is a lightweight check to see if data exists for given filter criteria.
    Much faster than actually fetching data, and helps refine queries.

    Args:
        client: SDMX client instance (from the gateway pool)
        dataflow_id: The dataflow to check
        filters: Dictionary of dimension_id -> code to filter by
        agency_id: The agency that owns the dataflow
        ctx: MCP context for progress reporting
    """
    try:
        from config import get_constraint_strategy

        agency_id = agency_id or client.agency_id

        # Validate input
        if not validate_dataflow_id(dataflow_id):
            return {
                "error": f"Invalid dataflow_id format: {dataflow_id}",
                "hint": "Dataflow IDs should contain only letters, numbers, and underscores",
            }

        if ctx:
            await ctx.info(f"Checking data availability for: {dataflow_id}")

        # Reject filters that name no dimension of this dataflow. Silently
        # dropping them used to return the whole-dataflow answer while
        # reporting the filter as checked, so a stale dimension id (GEO_PICT,
        # renamed to REF_AREA in DSD_SDG 4.x) produced a confident count for a
        # selection nobody asked about.
        if filters:
            structure = await client.get_structure_summary(
                dataflow_id=dataflow_id,
                agency_id=agency_id,
            )
            valid = [
                dim.id for dim in sorted(structure.dimensions, key=lambda d: d.position)
            ]
            unknown = [key for key in filters if key not in set(valid) | {"TIME_PERIOD"}]
            if unknown:
                return {
                    "dataflow_id": dataflow_id,
                    "has_constraint": False,
                    "error": (
                        "Unknown dimension(s) for " + dataflow_id + ": "
                        + ", ".join(sorted(unknown))
                    ),
                    "interpretation": [
                        "**Valid dimensions for " + dataflow_id + ":** " + ", ".join(valid),
                        "**Unknown filter(s) rejected:** " + ", ".join(sorted(unknown)),
                    ],
                    "recommendation": (
                        "Re-run using dimension ids from the list above. Dimension ids "
                        "change between dataflow versions, so one that worked on an "
                        "earlier version may no longer exist. Call "
                        "get_dataflow_structure() to see the current dimensions."
                    ),
                }

        strategy = get_constraint_strategy(client.endpoint_key, "single_flow")
        if strategy == "availableconstraint":
            availability = await _get_exact_availability_from_endpoint(
                client=client,
                dataflow_id=dataflow_id,
                agency_id=agency_id,
                filters=filters,
            )
        else:
            availability = await client.get_actual_availability(
                dataflow_id=dataflow_id,
                agency_id=agency_id,
                ctx=ctx,
            )

        result: dict[str, Any] = {
            "discovery_level": "availability",
            "dataflow_id": dataflow_id,
            "agency_id": agency_id,
            "has_constraint": availability.get("has_constraint", False),
            "constraint_id": availability.get("constraint_id"),
            "constraint_type": availability.get("constraint_type"),
            "note": availability.get("note"),
            "time_range": availability.get("time_range"),
            "cube_regions": availability.get("cube_regions", []),
            "interpretation": availability.get("interpretation", []),
            "dimension_values_checked": filters,
            "data_exists": availability.get("data_exists"),
            "observation_count": availability.get("observation_count"),
            "recommendation": availability.get("recommendation"),
        }

        return result

    except Exception as e:
        logger.exception("Failed to check availability for %s", dataflow_id)
        return {
            "error": str(e),
            "dataflow_id": dataflow_id,
            "hint": "This endpoint might not support availability queries. Try build_data_url() directly.",
        }


async def _get_exact_availability_from_endpoint(
    client: SDMXProgressiveClient,
    dataflow_id: str,
    agency_id: str,
    filters: dict[str, str] | None,
) -> dict[str, Any]:
    """Query /availableconstraint in exact mode for a dataflow selection."""
    key, time_period = await _build_availableconstraint_key(
        client=client,
        dataflow_id=dataflow_id,
        agency_id=agency_id,
        filters=filters or {},
    )
    base_url = client.base_url.rstrip("/")
    url = (
        base_url
        + "/availableconstraint/"
        + dataflow_id
        + "/"
        + key
        + "/all/all"
    )
    params = {"mode": "exact"}
    if time_period:
        params["startPeriod"] = time_period
        params["endPeriod"] = time_period
    url += "?" + urlencode(params)

    session = await client._get_session()
    response = await session.get(
        url,
        headers={"Accept": "application/vnd.sdmx.structure+xml;version=2.1"},
        timeout=120,
    )
    response.raise_for_status()

    return _parse_availableconstraint_response(
        response.content,
        dataflow_id=dataflow_id,
        filters=filters or {},
        source_url=url,
    )


async def _build_availableconstraint_key(
    client: SDMXProgressiveClient,
    dataflow_id: str,
    agency_id: str,
    filters: dict[str, str] | None,
) -> tuple[str, str | None]:
    """Build a correctly ordered key and extract any time-period filter."""
    filters = filters or {}
    structure = await client.get_structure_summary(
        dataflow_id=dataflow_id,
        agency_id=agency_id,
    )

    key_parts: list[str] = []
    time_period: str | None = None
    for dim in sorted(structure.dimensions, key=lambda d: d.position):
        if dim.type == "TimeDimension":
            time_period = filters.get(dim.id) or filters.get("TIME_PERIOD")
            continue
        key_parts.append(filters.get(dim.id, ""))

    # A key with no filters set joins to e.g. "..": path normalisation then
    # collapses ".../<dataflow_id>/.." to "...", silently dropping the
    # dataflow from the request URL (see incident notes for DF_ADBKI/SPC).
    # Only fall back to the wildcard when every part is empty; a partially
    # filled key (e.g. "A..FJ") is legitimate SDMx and must be preserved.
    if not any(key_parts):
        return "all", time_period

    return ".".join(key_parts), time_period


def _parse_availableconstraint_response(
    xml_content: bytes,
    dataflow_id: str,
    filters: dict[str, str],
    source_url: str,
) -> dict[str, Any]:
    """Parse an exact availableconstraint response into tool output."""
    root = ET.fromstring(xml_content)
    constraint = root.find(".//str:ContentConstraint", SDMX_NAMESPACES)
    if constraint is None:
        return {
            "dataflow_id": dataflow_id,
            "has_constraint": False,
            "interpretation": ["No ContentConstraint returned by provider."],
            "recommendation": "Try querying the data directly.",
        }

    observation_count = _extract_observation_count(constraint)
    cube_regions: list[dict[str, Any]] = []
    time_range = _extract_time_range_and_regions(constraint, cube_regions)
    sentinel_empty = _is_inverted_empty_time_range(time_range)
    if sentinel_empty:
        time_range = None

    has_data = observation_count is None or observation_count > 0

    interpretation: list[str] = [
        "**Dataflow:** " + dataflow_id,
        "**Availability source:** /availableconstraint (mode=exact)",
    ]
    if filters:
        interpretation.append("**Filters checked:** " + ", ".join(
            key + "=" + value for key, value in filters.items()
        ))
    if observation_count is not None:
        interpretation.append("**Observation count:** " + str(observation_count))
    if sentinel_empty:
        interpretation.append(
            "**Provider note:** SPC returned an empty sentinel time range "
            "(9999-01-01 to 0001-12-31) with obs_count=0."
        )
    elif time_range:
        interpretation.append(
            "**Time range:** " + str(time_range["start"]) + " to " + str(time_range["end"])
        )

    recommendation = (
        "Use build_data_url() to fetch data for this selection."
        if has_data
        else "No data exists for this exact selection. Relax one filter or widen the time range."
    )

    return {
        "dataflow_id": dataflow_id,
        "has_constraint": True,
        "constraint_id": constraint.get("id"),
        # Actual means combinations with confirmed data; Allowed means merely
        # schema-permitted. Reporting Allowed as if it were Actual makes every
        # availability answer over-optimistic, so carry the distinction.
        "constraint_type": constraint.get("type"),
        "time_range": time_range,
        "cube_regions": cube_regions,
        "interpretation": interpretation,
        "dimension_values_checked": filters or None,
        "data_exists": has_data,
        "observation_count": observation_count,
        "recommendation": recommendation,
        "source_url": source_url,
    }


def _extract_observation_count(constraint: ET.Element) -> int | None:
    """Extract provider-specific obs_count annotation if present."""
    for annotation in constraint.findall(".//com:Annotation", SDMX_NAMESPACES):
        if annotation.get("id") != "obs_count":
            continue
        title = annotation.find("./com:AnnotationTitle", SDMX_NAMESPACES)
        if title is not None and title.text:
            try:
                return int(title.text)
            except ValueError:
                return None
    return None


def _extract_time_range_and_regions(
    constraint: ET.Element,
    cube_regions: list[dict[str, Any]],
) -> dict[str, str] | None:
    """Extract cube regions plus overall time range from a constraint."""
    time_starts: list[str] = []
    time_ends: list[str] = []

    for cube_region in constraint.findall(".//str:CubeRegion", SDMX_NAMESPACES):
        region_keys: dict[str, list[str]] = {}
        for key_value in cube_region.findall("./com:KeyValue", SDMX_NAMESPACES):
            dim_id = key_value.get("id", "")
            values = [
                value.text for value in key_value.findall("./com:Value", SDMX_NAMESPACES)
                if value.text
            ]
            time_range = key_value.find("./com:TimeRange", SDMX_NAMESPACES)
            if time_range is not None:
                start_el = time_range.find("./com:StartPeriod", SDMX_NAMESPACES)
                end_el = time_range.find("./com:EndPeriod", SDMX_NAMESPACES)
                values = []
                if start_el is not None and start_el.text:
                    time_starts.append(start_el.text[:10])
                if end_el is not None and end_el.text:
                    time_ends.append(end_el.text[:10])
            if values:
                region_keys[dim_id] = values
        cube_regions.append({
            "included": cube_region.get("include", "true") == "true",
            "keys": region_keys,
        })

    if not time_starts or not time_ends:
        return None
    return {
        "start": min(time_starts),
        "end": max(time_ends),
    }


def _is_inverted_empty_time_range(time_range: dict[str, str] | None) -> bool:
    """Detect the SPC empty-result sentinel time range."""
    if not time_range:
        return False
    return (
        time_range.get("start") == "9999-01-01"
        and time_range.get("end") == "0001-12-31"
    )


async def validate_query(
    client: SDMXProgressiveClient,
    dataflow_id: str,
    key: str | None = None,
    filters: dict[str, str] | None = None,
    start_period: str | None = None,
    end_period: str | None = None,
    agency_id: str | None = None,
    ctx: Context[Any, Any] | None = None,
) -> dict[str, Any]:
    """
    Validate SDMX query parameters before building URL.

    Checks that the dataflow exists, dimensions are valid, and codes exist.
    Returns detailed validation results and suggestions.

    Args:
        client: SDMX client instance (from the gateway pool)
        dataflow_id: The dataflow to query
        key: SDMX key string (dimension values separated by dots)
        filters: Dictionary of dimension_id -> code (alternative to key)
        start_period: Start time period (e.g., "2020")
        end_period: End time period (e.g., "2023")
        agency_id: The agency that owns the dataflow
        ctx: MCP context for progress reporting
    """
    agency_id = agency_id or client.agency_id

    validation_results: dict[str, Any] = {
        "is_valid": True,
        "errors": [],
        "warnings": [],
        "validated_params": {},
    }

    errors: list[dict[str, Any]] = []
    warnings: list[dict[str, Any]] = []

    try:
        # Validate dataflow_id format
        if not validate_dataflow_id(dataflow_id):
            validation_results["is_valid"] = False
            errors.append(
                {
                    "field": "dataflow_id",
                    "message": f"Invalid dataflow_id format: {dataflow_id}",
                    "hint": "Dataflow IDs should contain only letters, numbers, and underscores",
                }
            )
            validation_results["errors"] = errors
            return validation_results

        # Validate periods if provided
        if start_period and not validate_period(start_period):
            warnings.append(
                {
                    "field": "start_period",
                    "message": f"Unusual period format: {start_period}",
                    "hint": "Common formats: YYYY, YYYY-MM, YYYY-Q1, YYYY-W01",
                }
            )

        if end_period and not validate_period(end_period):
            warnings.append(
                {
                    "field": "end_period",
                    "message": f"Unusual period format: {end_period}",
                    "hint": "Common formats: YYYY, YYYY-MM, YYYY-Q1, YYYY-W01",
                }
            )

        # Get dataflow structure to validate dimensions
        if ctx:
            await ctx.info(f"Validating query parameters for: {dataflow_id}")

        structure = await client.get_structure_summary(
            dataflow_id=dataflow_id,
            agency_id=agency_id,
            ctx=ctx,
        )

        if not structure:
            validation_results["is_valid"] = False
            errors.append(
                {
                    "field": "dataflow_id",
                    "message": f"Dataflow not found: {dataflow_id}",
                    "hint": "Use list_dataflows() to discover available dataflows",
                }
            )
            validation_results["errors"] = errors
            validation_results["warnings"] = warnings
            return validation_results

        # Build dimension lookup from structure summary
        structure_dict = _extract_dict(structure)
        dims_list = structure_dict.get("dimensions", [])

        dimensions: dict[str, dict[str, Any]] = {}
        for d in dims_list:
            d_dict = _extract_dict(d)
            dim_id = d_dict.get("id", "")
            if dim_id:
                dimensions[dim_id] = d_dict

        # Validate filters if provided
        if filters:
            for dim_id, _ in filters.items():
                if dim_id == "TIME_PERIOD":
                    warnings.append(
                        {
                            "field": "filters.TIME_PERIOD",
                            "message": "TIME_PERIOD should use startPeriod/endPeriod parameters, not filters",
                            "hint": "Pass start_period/end_period instead",
                        }
                    )
                    continue
                if dim_id not in dimensions:
                    errors.append(
                        {
                            "field": f"filters.{dim_id}",
                            "message": f"Unknown dimension: {dim_id}",
                            "available_dimensions": list(dimensions.keys()),
                        }
                    )
                    validation_results["is_valid"] = False

        # Validate key if provided
        if key and not validate_sdmx_key(key):
            warnings.append(
                {
                    "field": "key",
                    "message": f"Key format may be invalid: {key}",
                    "hint": "Keys should be dot-separated dimension values",
                }
            )

        validation_results["errors"] = errors
        validation_results["warnings"] = warnings
        validation_results["validated_params"] = {
            "dataflow_id": dataflow_id,
            "agency_id": agency_id,
            "dimension_count": len(dimensions),
            "dimensions": list(dimensions.keys()),
        }

        if start_period:
            validation_results["validated_params"]["start_period"] = start_period
        if end_period:
            validation_results["validated_params"]["end_period"] = end_period

        return validation_results

    except Exception as e:
        logger.exception("Failed to validate query for %s", dataflow_id)
        validation_results["is_valid"] = False
        errors.append({"field": "general", "message": str(e)})
        validation_results["errors"] = errors
        return validation_results


def _get_accept_header(output_format: str, endpoint_key: str | None = None) -> str:
    """Accept header for a data format, honouring per-provider divergence."""
    from config import get_data_accept

    return get_data_accept(endpoint_key, output_format)


async def build_data_url(
    client: SDMXProgressiveClient,
    dataflow_id: str,
    key: str | None = None,
    filters: dict[str, str] | None = None,
    start_period: str | None = None,
    end_period: str | None = None,
    agency_id: str | None = None,
    output_format: str = "csv",
    include_headers: bool = True,
    ctx: Context[Any, Any] | None = None,
) -> dict[str, Any]:
    """
    Build a complete SDMX data URL for fetching actual data.

    This is the final step in the progressive discovery workflow.
    The URL can be used directly to fetch data via HTTP.

    Args:
        client: SDMX client instance (from the gateway pool)
        dataflow_id: The dataflow to query
        key: SDMX key string (dimension values separated by dots)
        filters: Dictionary of dimension_id -> code (alternative to key)
        start_period: Start time period
        end_period: End time period
        agency_id: The agency that owns the dataflow
        output_format: Desired output format ('csv', 'json', 'xml')
        include_headers: Whether to include HTTP headers in response
        ctx: MCP context for progress reporting
    """
    try:
        flow_ref = await data_flow_ref(client, dataflow_id, agency_id, ctx)
        agency_id = flow_ref.split(",")[0] if "," in flow_ref else agency_id or client.agency_id

        # Validate first
        validation = await validate_query(
            client=client,
            dataflow_id=dataflow_id,
            key=key,
            filters=filters,
            start_period=start_period,
            end_period=end_period,
            agency_id=agency_id,
            ctx=ctx,
        )

        if not validation.get("is_valid", False):
            return {
                "error": "Validation failed",
                "validation_errors": validation.get("errors", []),
                "hint": "Fix the validation errors and try again",
            }

        # Build the data key
        data_key: str
        if key:
            data_key = key
        elif filters:
            # Get structure to build key from filters
            structure = await client.get_structure_summary(
                dataflow_id=dataflow_id,
                agency_id=agency_id,
                ctx=ctx,
            )

            if structure:
                structure_dict = _extract_dict(structure)
                dims_list = structure_dict.get("dimensions", [])

                dimensions_sorted: list[dict[str, Any]] = []
                for d in dims_list:
                    d_dict = _extract_dict(d)
                    dimensions_sorted.append(d_dict)

                dimensions_sorted.sort(key=lambda x: x.get("position", 0))

                key_parts: list[str] = []
                for dim in dimensions_sorted:
                    dim_id = str(dim.get("id", ""))
                    if dim.get("type") == "TimeDimension":
                        continue
                    code = filters.get(dim_id, "") if dim_id else ""
                    key_parts.append(code)
                data_key = ".".join(key_parts)
            else:
                data_key = "all"
        else:
            data_key = "all"

        # Build URL using client's base_url
        base_url = client.base_url.rstrip("/")

        # Construct the data URL
        url = f"{base_url}/data/{flow_ref}/{data_key}"

        # Add query parameters
        params: list[str] = ["dimensionAtObservation=AllDimensions"]
        if start_period:
            params.append(f"startPeriod={quote(start_period)}")
        if end_period:
            params.append(f"endPeriod={quote(end_period)}")

        if params:
            url += "?" + "&".join(params)

        # Build result
        result: dict[str, Any] = {
            "url": url,
            "method": "GET",
            "dataflow_id": dataflow_id,
            "agency_id": agency_id,
            "key": data_key,
            "format": output_format,
        }

        # Computed once so the returned headers and the usage curl line can
        # never disagree about which media type the endpoint actually accepts.
        accept = _get_accept_header(output_format, getattr(client, "endpoint_key", None))

        if include_headers:
            result["headers"] = {
                "Accept": accept,
                "Accept-Language": "en",
            }

        if start_period:
            result["start_period"] = start_period
        if end_period:
            result["end_period"] = end_period

        validation_warnings = validation.get("warnings", [])
        if validation_warnings:
            result["warnings"] = validation_warnings

        result["usage"] = f"curl -H 'Accept: {accept}' '{url}'"

        return result

    except Exception as e:
        logger.exception("Failed to build URL for %s", dataflow_id)
        return {"error": str(e), "dataflow_id": dataflow_id}


async def get_discovery_guide(
    client: SDMXProgressiveClient,
    ctx: Context[Any, Any] | None = None,
) -> dict[str, Any]:
    """
    Get a guide on how to use the progressive discovery workflow.

    Args:
        client: SDMX client instance (from the gateway pool)
        ctx: MCP context

    Returns:
        Dictionary with workflow steps and examples
    """
    # ctx is unused but kept for API consistency
    _ = ctx
    return {
        "title": "SDMX Progressive Discovery Workflow",
        "description": "A step-by-step approach to finding and querying SDMX data",
        "current_endpoint": {
            "base_url": client.base_url,
            "agency_id": client.agency_id,
        },
        "steps": [
            {
                "step": 1,
                "name": "Discover Dataflows",
                "tool": "list_dataflows",
                "description": "Find available statistical domains",
                "example": "list_dataflows(keywords=['population', 'census'])",
            },
            {
                "step": 2,
                "name": "Get Structure",
                "tool": "get_dataflow_structure",
                "description": "Understand the dimensions of a dataflow",
                "example": "get_dataflow_structure('DF_POP')",
            },
            {
                "step": 3,
                "name": "Explore Codes",
                "tool": "get_dimension_codes",
                "description": "See available values for each dimension",
                "example": "get_dimension_codes('DF_POP', 'GEO')",
            },
            {
                "step": 4,
                "name": "Check Availability",
                "tool": "get_data_availability",
                "description": "Verify data exists for your query",
                "example": "get_data_availability('DF_POP', filters={'GEO': 'FJ'})",
            },
            {
                "step": 5,
                "name": "Build URL",
                "tool": "build_data_url",
                "description": "Generate the final data retrieval URL",
                "example": "build_data_url('DF_POP', filters={'GEO': 'FJ'})",
            },
            {
                "step": 6,
                "name": "Probe Exact Query",
                "tool": "probe_data_url",
                "description": "Confirm the exact URL is non-empty before consuming it",
                "example": "probe_data_url(data_url='https://example.org/rest/data/DF_POP/A.FJ')",
            },
            {
                "step": 7,
                "name": "Recover from Empty Results",
                "tool": "suggest_nonempty_queries",
                "description": "Suggest nearby non-empty relaxations when the exact query is empty",
                "example": "suggest_nonempty_queries(data_url='https://example.org/rest/data/DF_POP/A.FJ')",
            },
        ],
        "tips": [
            "Use keywords to filter dataflows by topic",
            "Start with overview, then drill down progressively",
            "Check availability before building final URLs",
            "Probe exact URLs before downstream rendering or dashboard updates",
            "Use suggest_nonempty_queries() instead of guessing which filter to relax",
            "Use pagination for large result sets",
        ],
    }


async def build_sdmx_key(
    client: SDMXProgressiveClient,
    dataflow_id: str,
    filters: dict[str, str],
    agency_id: str | None = None,
    ctx: Context[Any, Any] | None = None,
) -> dict[str, Any]:
    """
    Build an SDMX key string from dimension filters.

    The key is used in SDMX URLs to filter data.
    Format: value1.value2.value3 (one value per dimension in order)

    Args:
        client: SDMX client instance (from the gateway pool)
        dataflow_id: The dataflow to build key for
        filters: Dictionary of dimension_id -> code
        agency_id: The agency that owns the dataflow
        ctx: MCP context for progress reporting

    Returns:
        Dictionary with the built key and explanation
    """
    try:
        agency_id = agency_id or client.agency_id

        # Get structure to understand dimension order
        structure = await client.get_structure_summary(
            dataflow_id=dataflow_id,
            agency_id=agency_id,
            ctx=ctx,
        )

        if not structure:
            return {
                "error": f"Could not get structure for dataflow: {dataflow_id}",
                "hint": "Use list_dataflows() to find valid dataflow IDs",
            }

        # Sort dimensions by position
        structure_dict = _extract_dict(structure)
        dims_list = structure_dict.get("dimensions", [])

        dimensions_sorted: list[dict[str, Any]] = []
        for d in dims_list:
            d_dict = _extract_dict(d)
            dimensions_sorted.append(d_dict)

        dimensions_sorted.sort(key=lambda x: x.get("position", 0))

        # Build key parts
        key_parts: list[str] = []
        dimension_mapping: list[dict[str, Any]] = []

        for dim in dimensions_sorted:
            dim_id = str(dim.get("id", ""))
            if dim.get("type") == "TimeDimension":
                continue
            code = filters.get(dim_id, "")  # Empty string = all values
            key_parts.append(code)
            dimension_mapping.append(
                {
                    "position": dim.get("position", len(dimension_mapping)),
                    "dimension": dim_id,
                    "value": code if code else "(all)",
                }
            )

        key = ".".join(key_parts)

        return {
            "key": key,
            "dataflow_id": dataflow_id,
            "dimension_count": len(dimensions_sorted),
            "dimension_mapping": dimension_mapping,
            "filters_applied": {k: v for k, v in filters.items() if v},
            "usage": f"Use this key in data URLs: /data/{dataflow_id}/{key}",
        }

    except Exception as e:
        logger.exception("Failed to build key for %s", dataflow_id)
        return {"error": str(e), "dataflow_id": dataflow_id}
