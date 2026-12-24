"""
Configuration for SDMX MCP Gateway

This module handles configuration for different SDMX endpoints.
The base URL can be set via environment variable or changed in code.

Constraint strategies (per endpoint):
    single_flow: How to fetch constraints for a single dataflow.
        - "availableconstraint"  /availableconstraint/{flow}/all/all/all
          Dynamic query returning Actual constraint with all dims + time range.
        - "references"           /dataflow/{agency}/{flow}/latest?references=contentconstraint
          Static constraints attached to the dataflow metadata. May return
          Actual or Allowed; may only cover a subset of dimensions.
        - None                   No single-flow constraint support.

    bulk: How to search constraints across all dataflows at once.
        - "contentconstraint"    /contentconstraint/{agency}/all/latest?detail=full
          All ContentConstraints in one call. Only SPC has Actual here; ECB has
          Allowed only.
        - "availableconstraint"  /availableconstraint/all/all/all/all
          Dynamic query for all flows. Only UNICEF supports this.
        - None                   No bulk support. Cross-dataflow search must
          iterate per-flow (slow) or is unavailable.
"""

import os
from typing import Any

# Current active configuration (can be changed at runtime)
_current_endpoint_key = os.getenv("SDMX_ENDPOINT", "SPC")

# Allow direct URL override via environment variable
_env_base_url = os.getenv("SDMX_BASE_URL")
_env_agency_id = os.getenv("SDMX_AGENCY_ID")

# SDMX endpoints with constraint strategy metadata (verified February 2026)
#
# Constraint strategies are derived from live testing documented in
# sdmx-endpoint-constraint-matrix.md at the repository root.
SDMX_ENDPOINTS: dict[str, dict[str, Any]] = {
    "SPC": {
        "name": "Pacific Data Hub",
        "link_format": "csv",
        "base_url": "https://stats-sdmx-disseminate.pacificdata.org/rest",
        "agency_id": "SPC",
        "description": "Pacific regional statistics",
        "constraints": {
            "single_flow": "availableconstraint",
            "bulk": "contentconstraint",
        },
        "references_support": ["none", "children", "parents", "all"],
        # Reference metadata via the .Stat Suite v2 MSD query. Verified 2026-07-29.
        "metadata": {"v2_path": "/v2", "status": "supported"},
    },
    "FBOS": {
        "name": "Fiji Bureau of Statistics",
        "base_url": "https://data-sdmx-disseminate.statsfiji.gov.fj/rest",
        "agency_id": "FBOS",
        "description": "Fiji official national statistics",
        "constraints": {
            "single_flow": "availableconstraint",
            "bulk": "contentconstraint",
        },
        "references_support": ["none", "children", "parents", "all"],
        # Reference metadata via the .Stat Suite v2 MSD query. Verified 2026-07-29.
        "metadata": {"v2_path": "/v2", "status": "supported"},
    },
    "SBS": {
        "name": "Samoa Bureau of Statistics",
        "base_url": "https://data-sdmx-disseminate.sbs.gov.ws/rest",
        "agency_id": "SBS",
        "description": "Samoa official national statistics",
        "constraints": {
            "single_flow": "availableconstraint",
            "bulk": "contentconstraint",
        },
        "references_support": ["none", "children", "parents", "all"],
        # Reference metadata via the .Stat Suite v2 MSD query. Verified 2026-07-29.
        "metadata": {"v2_path": "/v2", "status": "supported"},
    },
    "ECB": {
        "name": "European Central Bank",
        "base_url": "https://data-api.ecb.europa.eu/service",
        "agency_id": "ECB",
        "description": "European financial and economic statistics",
        "constraints": {
            # ECB does not support /availableconstraint/ (404).
            # ?references=contentconstraint returns Allowed constraints only.
            "single_flow": "references",
            # Bulk returns Allowed constraints (no Actual).
            "bulk": "contentconstraint",
        },
        "references_support": ["none", "children", "parents", "all"],
        # ECB never implemented standard SDMx-CSV. Its own 406 body lists
        # text/csv and application/vnd.ecb.data+csv;version=1.0.0 instead.
        # Verified live 2026-07-27. Both the "csv" and "sdmx-csv" aliases
        # resolve to the same standard type elsewhere, so both are overridden
        # here; otherwise a caller passing output_format="sdmx-csv" would
        # still hit the 406.
        "data_formats": {"csv": "text/csv", "sdmx-csv": "text/csv"},
    },
    "UNICEF": {
        "name": "UNICEF",
        "base_url": "https://sdmx.data.unicef.org/ws/public/sdmxapi/rest",
        "agency_id": "UNICEF",
        "description": "Children and youth statistics",
        "constraints": {
            "single_flow": "availableconstraint",
            # UNICEF is the only provider where wildcard availableconstraint works.
            "bulk": "availableconstraint",
        },
        "references_support": ["none", "children", "parents", "all"],
    },
    "IMF": {
        "name": "International Monetary Fund",
        "base_url": "https://api.imf.org/external/sdmx/2.1",
        "agency_id": "IMF.STA",
        "description": "Global financial statistics",
        "constraints": {
            "single_flow": "availableconstraint",
            # No bulk endpoint. /contentconstraint returns 204 for all agencies.
            "bulk": None,
        },
        "references_support": ["none", "children", "parents", "all"],
    },
    "OECD": {
        "name": "OECD",
        "link_format": "csv",
        "base_url": "https://sdmx.oecd.org/public/rest",
        "agency_id": "OECD",
        "description": "OECD countries economic and social statistics",
        "constraints": {
            # Note: OECD dataflow IDs use DSD@DF format (e.g. DSD_PRICES@DF_PRICES_ALL).
            "single_flow": "availableconstraint",
            "bulk": None,
        },
        # OECD publishes dataflows under ~50 sub-agencies (OECD.CTP.TPS, etc.),
        # not under bare "OECD". Use "all" to list dataflows across sub-agencies.
        "dataflow_agency": "all",
        # OECD answers 429 after a few dozen requests: find_data details one match
        # only, and an empty query is not relaxed filter by filter.
        "search_details": 1,
        "references_support": ["none", "children", "parents", "all"],
        # Reference metadata via the .Stat Suite v2 MSD query. Verified 2026-07-29.
        "metadata": {"v2_path": "/v2", "status": "supported"},
    },
    "ESTAT": {
        "name": "Eurostat",
        "base_url": "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1",
        "agency_id": "ESTAT",
        "description": "European Union official statistics",
        "constraints": {
            # ESTAT returns 405 for /availableconstraint/ and 400/404 for references.
            "single_flow": None,
            "bulk": None,
        },
        # ESTAT rejects ?references=all and ?references=parents (400).
        "references_support": ["none", "children", "descendants"],
    },
    "ILO": {
        "name": "International Labour Organization",
        "base_url": "https://sdmx.ilo.org/rest",
        "agency_id": "ILO",
        "description": "Labour and employment statistics",
        "constraints": {
            # /availableconstraint/ returns 500 but ?references=all includes
            # Actual constraints with full dimension coverage. Bulk detail=full
            # returns 413 (1095 constraints).
            "single_flow": "references_all",
            "bulk": None,
        },
        "references_support": ["none", "children", "parents", "all"],
        # ILO: /v2/ routes but the metadata query answers 500
        # "The method or operation is not implemented". Verified 2026-07-29.
        "metadata": {"status": "unsupported",
                     "reason": "v2 metadata query is not implemented (HTTP 500)"},
    },
    "ABS": {
        "name": "Australian Bureau of Statistics",
        "link_format": "csv",
        "base_url": "https://data.api.abs.gov.au/rest",
        "agency_id": "ABS",
        "description": "Australian official statistics",
        "constraints": {
            # /availableconstraint/ works for most dataflows (Actual).
            # Some census dataflows return 500 — handled by error recovery.
            "single_flow": "availableconstraint",
            "bulk": None,
        },
        "references_support": ["none", "children", "parents", "all"],
        # ABS: /v2/ routes but the metadata query answers 404
        # "Could not find Dataflow and/or DSD". Verified 2026-07-29.
        "metadata": {"status": "unsupported",
                     "reason": "v2 metadata query returns 404 for known dataflows"},
    },
    "BIS": {
        "name": "Bank for International Settlements",
        "base_url": "https://stats.bis.org/api/v1",
        "agency_id": "BIS",
        "description": "International financial statistics",
        "constraints": {
            # /availableconstraint/ works per-flow (Actual).
            "single_flow": "availableconstraint",
            "bulk": None,
        },
        "references_support": ["none", "children", "parents", "all"],
    },
    "STATSNZ": {
        "name": "Stats NZ (Aotearoa Data Explorer)",
        "base_url": "https://api.data.stats.govt.nz/rest",
        "agency_id": "STATSNZ",
        "description": "New Zealand official statistics",
        "constraints": {
            # Live-probed 2026-04-21:
            # - /availableconstraint/{flow}/all/all/all returns Actual
            #   ContentConstraint with per-dimension KeyValues (~3.6KB).
            # - /contentconstraint/STATSNZ/all/latest returns 50MB+ and times
            #   out; wildcard /availableconstraint/all/all/all/all returns 500.
            "single_flow": "availableconstraint",
            "bulk": None,
        },
        "references_support": ["none", "children", "parents", "all"],
        # Subscription-gated API. Client reads the env var and injects the
        # header as a default on httpx.AsyncClient so every request carries it.
        "auth": {
            "header": "Ocp-Apim-Subscription-Key",
            "env": "SDMX_STATSNZ_KEY",
        },
        # Stats NZ's APIM gateway ignores the SDMX Accept header and returns
        # SDMX-JSON by default for structural metadata. The client parses XML,
        # so force format=xml on every request via a default query param.
        "default_query_params": {
            "format": "xml",
        },
    },
    # .Stat Suite instances added 2026-12-10, from the endpoints the migration
    # readiness scanner (spc/migra) and the SDMx Global Discovery Service list.
    # Development, QA and registry-only services were left out. Live-probed
    # 2026-12-10: every references value answers 200, /availableconstraint/
    # returns Actual with the obs_count annotation, bare-flow data URLs work.
    "FSO": {
        "name": "Swiss Federal Statistical Office (stats.swiss)",
        "base_url": "https://disseminate.stats.swiss/rest",
        "agency_id": "CH1",
        "description": "Swiss official statistics",
        "constraints": {
            "single_flow": "availableconstraint",
            # Dataflows are owned by ~40 sub-agencies (CH1.AHBB, CH1.SSV, ...),
            # so one agency's /contentconstraint/ would cover only a slice.
            "bulk": None,
        },
        # Like OECD: list across the sub-agencies.
        "dataflow_agency": "all",
        "references_support": ["none", "children", "parents", "all"],
        # Reference metadata via the .Stat Suite v2 MSD query. Verified 2026-12-10.
        "metadata": {"v2_path": "/v2", "status": "supported"},
    },
    "STATEC": {
        "name": "STATEC Luxembourg (LUSTAT)",
        "base_url": "https://lustat.statec.lu/rest",
        "agency_id": "LU1",
        "description": "Luxembourg official statistics",
        "constraints": {
            "single_flow": "availableconstraint",
            # /contentconstraint/LU1/all/latest: ~5 MB, ~13 s, Actual constraints.
            "bulk": "contentconstraint",
        },
        "references_support": ["none", "children", "parents", "all"],
        # STATEC: the v2 metadata query answers 422 "Unable to generate SQL"
        # for every dataflow tried. Verified 2026-12-10.
        "metadata": {"status": "unsupported",
                     "reason": "v2 metadata query fails (HTTP 422)"},
    },
    "NBB": {
        "name": "National Bank of Belgium (NBB.Stat)",
        "base_url": "https://nsidisseminate-stat.nbb.be/rest",
        "agency_id": "BE2",
        "description": "Belgian economic and financial statistics",
        "constraints": {
            "single_flow": "availableconstraint",
            # /contentconstraint/BE2/all/latest: ~13 MB, ~6 s, Actual constraints.
            "bulk": "contentconstraint",
        },
        # Most flows are BE2's; ~30 use IMF DSDs and are owned by agency IMF.
        "dataflow_agency": "all",
        "references_support": ["none", "children", "parents", "all"],
        # Reference metadata via the .Stat Suite v2 MSD query. Verified 2026-12-10.
        "metadata": {"v2_path": "/v2", "status": "supported"},
    },
}


def get_constraint_strategy(endpoint_key: str, kind: str = "single_flow") -> str | None:
    """
    Get the constraint-fetching strategy for an endpoint.

    Args:
        endpoint_key: Key in SDMX_ENDPOINTS (e.g. "SPC", "ECB").
        kind: "single_flow" or "bulk".

    Returns:
        Strategy string ("availableconstraint", "references", "contentconstraint")
        or None if the endpoint does not support this kind of constraint query.
    """
    ep = SDMX_ENDPOINTS.get(endpoint_key)
    if ep is None:
        return None
    constraints = ep.get("constraints")
    if constraints is None:
        return None
    return constraints.get(kind)


def get_metadata_support(endpoint_key: str | None) -> dict[str, str] | None:
    """What this endpoint offers for reference metadata, if anything.

    None means the provider exposes no `/v2/` endpoint at all, so the MSD
    channel does not apply and only the DSD attribute fallback is available.
    """
    ep = SDMX_ENDPOINTS.get(endpoint_key) if endpoint_key else None
    if not ep:
        return None
    support = ep.get("metadata")
    return dict(support) if support else None


def get_dataflow_agency(endpoint_key: str) -> str | None:
    """
    Get the dataflow listing agency override for an endpoint.

    Some providers (e.g. OECD) publish dataflows under sub-agencies,
    requiring "all" instead of the bare agency_id for listing.

    Args:
        endpoint_key: Key in SDMX_ENDPOINTS (e.g. "OECD").

    Returns:
        Override agency string (e.g. "all") or None if no override needed.
    """
    ep = SDMX_ENDPOINTS.get(endpoint_key)
    if ep is None:
        return None
    return ep.get("dataflow_agency")


def get_best_references(endpoint_key: str | None, desired: str) -> str | None:
    """
    Return desired ?references= value if supported, or best fallback.

    Args:
        endpoint_key: Key in SDMX_ENDPOINTS, or None for unknown endpoints.
        desired: The desired references parameter (e.g. "all", "parents").

    Returns:
        The best supported references value, or None if no useful fallback exists.
    """
    if endpoint_key is None:
        return desired
    ep = SDMX_ENDPOINTS.get(endpoint_key)
    if ep is None:
        return desired
    supported = ep.get("references_support")
    if supported is None or desired in supported:
        return desired
    # "all" can fall back to "descendants" (includes children + constraints)
    if desired == "all" and "descendants" in supported:
        return "descendants"
    return None


_STANDARD_DATA_ACCEPT: dict[str, str] = {
    "csv": "application/vnd.sdmx.data+csv;version=1.0.0",
    "json": "application/vnd.sdmx.data+json;version=1.0.0",
    "xml": "application/vnd.sdmx.genericdata+xml;version=2.1",
    "generic": "application/vnd.sdmx.genericdata+xml;version=2.1",
    "structurespecific": "application/vnd.sdmx.structurespecificdata+xml;version=2.1",
    "sdmx-json": "application/vnd.sdmx.data+json;version=1.0.0",
    "sdmx-csv": "application/vnd.sdmx.data+csv;version=1.0.0",
    "sdmx-xml": "application/vnd.sdmx.genericdata+xml;version=2.1",
}


def get_data_accept(endpoint_key: str | None, output_format: str) -> str:
    """The media type this endpoint actually accepts for a data format.

    Most providers take the standard SDMx types. Where one does not, its
    entry declares a `data_formats` override; ECB is the case that forced
    this, answering 406 to standard SDMx-CSV.
    """
    fmt = output_format.lower()
    standard = _STANDARD_DATA_ACCEPT.get(fmt, _STANDARD_DATA_ACCEPT["csv"])
    ep = SDMX_ENDPOINTS.get(endpoint_key) if endpoint_key else None
    if not ep:
        return standard
    return ep.get("data_formats", {}).get(fmt, standard)


def get_current_config() -> dict[str, Any]:
    """
    Get current SDMX endpoint configuration.

    Reads from environment (SDMX_BASE_URL / SDMX_AGENCY_ID / SDMX_ENDPOINT)
    at call time; these values are process-wide and not mutated at runtime.

    Returns:
        Dict with base_url, agency_id, name, description, constraints
    """
    # If environment variables are set, use custom endpoint
    if _env_base_url:
        return {
            "name": "Custom SDMX Endpoint",
            "base_url": _env_base_url,
            "agency_id": _env_agency_id or "CUSTOM",
            "description": "Custom SDMX endpoint from environment",
            "constraints": {"single_flow": None, "bulk": None},
        }

    # Otherwise use configured endpoint
    if _current_endpoint_key in SDMX_ENDPOINTS:
        return SDMX_ENDPOINTS[_current_endpoint_key]

    # Fallback to SPC
    return SDMX_ENDPOINTS["SPC"]


# Startup-time module defaults. Captured from the current config at import
# time and never rewritten: this module has no set_endpoint() anymore. The
# per-session pool always passes explicit base_url / agency_id to
# SDMXProgressiveClient, so these values are only read by the legacy
# no-kwargs constructor path and by callers that explicitly import them.
SDMX_BASE_URL = get_current_config()["base_url"]
SDMX_AGENCY_ID = get_current_config()["agency_id"]
