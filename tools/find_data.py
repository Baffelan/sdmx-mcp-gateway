"""
Search and description for the short ("core") tool listing.

find_data answers with the short version: matching dataflows, and for the best
ones the codes that have data in each dimension, so that one search is usually
enough to write the query. describe_data is the longer version, asked for by
dataflow or by dimension. A list of codes is always complete or replaced by its
count: a partial list would read as if the missing codes did not exist.
"""

from __future__ import annotations

import asyncio
import logging
import math
import re
import unicodedata
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any

import httpx

from config import SDMX_ENDPOINTS, get_constraint_strategy, get_dataflow_agency
from tools.sdmx_tools import get_data_availability

if TYPE_CHECKING:
    from sdmx_progressive_client import SDMXProgressiveClient

logger = logging.getLogger(__name__)

MAX_DETAILED = 5
DETAIL_CHARS = 2400
# A very wide dataflow would use up the space of the matches after it.
WIDE_CHARS = 900
DETAIL_TIMEOUT_S = 8.0
AVAILABILITY_TIMEOUT_S = 20.0
EXPLAIN_TIMEOUT_S = 20.0
MAX_INLINE_CHARS = 200
MAX_INLINE_NAMES = 25
MAX_LISTED_CODES = 200
# Matches below this share of the best score are counted, unless they have the subject word.
WEAK = 1 / 3
MAX_SHOWN = 15
_STOPWORDS = frozenset("a an and at by for from in of on or the to with".split())


# Left out for a client whose tool list has no get_observations.
FIGURES_HINT = "Figures: get_observations. "
# The same for more_tools.
METHODOLOGY_HINT = "Methodology and sources: more_tools get_reference_metadata."


def plain(text: str) -> str:
    """Lower case, without accents or punctuation, for comparing names."""
    text = unicodedata.normalize("NFKD", text)
    text = "".join(c for c in text if not unicodedata.combining(c)).lower()
    return " ".join(re.findall(r"[^\W_]+", text))


def _words(text: str) -> list[str]:
    words = [w for w in plain(text).split() if w not in _STOPWORDS]
    return [w[:-1] if len(w) > 3 and w.endswith("s") and not w.endswith("ss") else w for w in words]


def rank_dataflows(
    dataflows: list[dict[str, Any]], topic: str
) -> list[tuple[float, bool, dict[str, Any]]]:
    """Dataflows matching any word of the topic, best first: (score, strong, dataflow).

    Rare words weigh more, the id and name more than the description, and a
    name that is mostly about the topic beats one that only mentions it.

    Strong matches score near the best, or have the topic's rarest word anywhere:
    "unemployment rate" must keep the SDG dataflow that mentions unemployment
    only in its description, since it may hold the most recent figures.
    """
    wanted = list(dict.fromkeys(_words(topic)))
    entries = []
    for flow in dataflows:
        name = _words(str(flow.get("name") or ""))
        title = name + _words(str(flow.get("id") or ""))
        body = " ".join(_words(str(flow.get("description") or "")))
        matches = {}
        for word in wanted:
            if word in title:
                matches[word] = 3.0
            elif any(t.startswith(word) for t in title):
                matches[word] = 1.5
            elif word in body.split():
                matches[word] = 1.0
            elif word in " ".join(title) or word in body:
                matches[word] = 0.5
        entries.append((flow, name, matches))
    found = {w: sum(w in m for _, _, m in entries) for w in wanted}
    rarest = min((n for n in found.values() if n), default=0)
    subject = {w for w, n in found.items() if n == rarest}
    ranked = []
    for flow, name, matches in entries:
        if not matches:
            continue
        # Damped, so that one rare word does not outweigh the subject itself.
        score = sum(
            s * math.sqrt(math.log(1 + len(entries) / found[w])) for w, s in matches.items()
        )
        about = sum(t in matches for t in name) / max(1, len(name))
        ranked.append((score * (1 + 2 * about), bool(subject & matches.keys()), flow))
    ranked.sort(key=lambda entry: -entry[0])
    best = ranked[0][0] if ranked else 0
    return [(s, has_subject or s >= best * WEAK, flow) for s, has_subject, flow in ranked]


def split_flow_id(client: SDMXProgressiveClient, dataflow_id: str) -> tuple[str, str]:
    """(agency, id) of a dataflow given as "ID" or, as find_data writes it, "AGENCY,ID"."""
    parts = dataflow_id.split(",")
    return (parts[0], parts[1]) if len(parts) > 1 else (client.agency_id, dataflow_id)


def _short_period(time_range: dict[str, Any] | None) -> str | None:
    if not time_range or not time_range.get("start") or not time_range.get("end"):
        return None
    start, end = str(time_range["start"]), str(time_range["end"])
    start = start[:4] if start[4:10] == "-01-01" else start[:7]
    end = end[:4] if end[4:10] == "-12-31" else end[:7]
    return start + " to " + end


async def available_codes(
    client: SDMXProgressiveClient,
    flow_id: str,
    agency: str,
    filters: dict[str, str] | None = None,
) -> dict[str, Any] | None:
    """Codes with data by dimension, or None when the provider does not say.

    ``confirmed`` is False when the provider only publishes what its schema allows.
    """
    cache_key = "available_" + agency + "," + flow_id + str(sorted((filters or {}).items()))
    cached = client._cache.get(cache_key)
    if cached is not None:
        return cached
    if get_constraint_strategy(client.endpoint_key, "single_flow") is None:
        return None
    try:
        result = await asyncio.wait_for(
            get_data_availability(client, flow_id, filters, agency), AVAILABILITY_TIMEOUT_S
        )
    except TimeoutError:
        return None
    if result.get("error"):
        # The provider's 404 for a selection means that nothing matches it.
        if not filters or "404" not in str(result["error"]):
            return None
        result = {"has_constraint": True, "observation_count": 0}
    if not result.get("has_constraint"):
        return None
    codes: dict[str, list[str]] = {}
    for region in result.get("cube_regions") or []:
        if region.get("included", True):
            for dim, values in region["keys"].items():
                codes[dim] = list(dict.fromkeys([*codes.get(dim, []), *values]))
    count = result.get("observation_count")
    answer = {
        "codes": codes,
        "period": _short_period(result.get("time_range")),
        "observations": count,
        "has_data": count > 0 if count is not None else any(codes.values()),
        "confirmed": result.get("constraint_type") != "Allowed",
    }
    client._cache.put(cache_key, answer)
    return answer


async def _dimension_ids(client: SDMXProgressiveClient, flow_id: str, agency: str) -> list[Any]:
    structure = await client.get_structure_summary(dataflow_id=flow_id, agency_id=agency)
    dims = sorted(structure.dimensions, key=lambda d: d.position)
    return [d for d in dims if d.type != "TimeDimension"]


def list_or_count(codes: list[str]) -> str:
    """Every code, or how many there are. Never a part of the list."""
    listed = " ".join(codes)
    return listed if len(listed) <= MAX_INLINE_CHARS else str(len(codes)) + " codes"


async def _details(client: SDMXProgressiveClient, flow: dict[str, Any]) -> dict[str, Any]:
    flow_id, agency = str(flow["id"]), str(flow.get("agency") or client.agency_id)
    # In turn: availability needs the same structure, which is cached by then.
    dims = await _dimension_ids(client, flow_id, agency)
    available = await available_codes(client, flow_id, agency)
    codes = available["codes"] if available else {}
    out: dict[str, Any] = {
        "dimensions": {d.id: list_or_count(codes[d.id]) if d.id in codes else "?" for d in dims}
    }
    if available:
        out["period"] = available["period"]
        if not available["confirmed"]:
            out["note"] = "codes the provider allows; not all have data"
    return out


async def find_data(
    client: SDMXProgressiveClient, query: str | list[str], limit: int | None = None
) -> dict[str, Any]:
    """Best dataflows per topic, the first few with their dimensions and codes."""
    topics = [t for t in ([query] if isinstance(query, str) else query) if t.strip()]
    agency = get_dataflow_agency(client.endpoint_key) or client.agency_id
    try:
        dataflows = await client.discover_dataflows(agency_id=agency, references="none")
    except Exception as exc:
        return {"total": 0, "dataflows": [], "next": "Error: " + str(exc)[:200]}

    ranked = [rank_dataflows(dataflows, topic) for topic in topics]
    ordered: dict[tuple[str, str], dict[str, Any]] = {}
    strong: set[tuple[str, str]] = set()
    worth_detail: set[tuple[str, str]] = set()
    for place in range(max(map(len, ranked), default=0)):
        for results in ranked:
            if place < len(results):
                score, is_strong, flow = results[place]
                key = (str(flow.get("agency") or ""), str(flow["id"]))
                ordered.setdefault(key, flow)
                if is_strong:
                    strong.add(key)
                    worth_detail.add(key)
    if not ordered:
        return {
            "total": 0,
            "dataflows": [],
            "next": "No match among " + str(len(dataflows)) + " dataflows of "
            + client.endpoint_key + ". Try other words, or another provider with endpoint.",
        }  # fmt: skip

    # An explicit limit shows that many, weak or not.
    if limit is None:
        shown = [(k, f) for k, f in ordered.items() if k in strong][:MAX_SHOWN]
    else:
        shown = list(ordered.items())[: max(1, limit)]
    detailed = SDMX_ENDPOINTS.get(client.endpoint_key, {}).get("search_details", MAX_DETAILED)
    tasks = {
        key: asyncio.create_task(_details(client, flow))
        for key, flow in [(k, f) for k, f in shown if k in worth_detail][:detailed]
    }
    if tasks:
        _, late = await asyncio.wait(tasks.values(), timeout=DETAIL_TIMEOUT_S)
        for task in late:
            task.cancel()
        await asyncio.gather(*tasks.values(), return_exceptions=True)

    entries = []
    spent = 0
    for key, flow in shown:
        owner, flow_id = key
        entry: dict[str, Any] = {
            "id": flow_id if owner in ("", client.agency_id) else owner + "," + flow_id,
            "name": str(flow.get("name") or ""),
        }
        task = tasks.get(key)
        if task and not task.cancelled() and task.exception() is None:
            details = task.result()
            size = len(str(details))
            # The best match always gets its details; the rest share what is left.
            if spent == 0 or (size <= WIDE_CHARS and spent + size <= DETAIL_CHARS):
                spent += size
                entry.update(details)
            else:
                # The names of its dimensions and its period, for a next step or a choice.
                entry.update(details, dimensions=" ".join(details["dimensions"]))
        elif task and not task.cancelled():
            logger.info("no details for %s: %s", flow_id, task.exception())
        entries.append(entry)

    hidden = len(ordered) - len(shown)
    return {
        "total": len(ordered),
        "dataflows": entries,
        "next": (str(hidden) + " weaker matches: set limit to see them. " if hidden else "")
        + FIGURES_HINT + "Code names, or codes not shown here: describe_data.",
    }


async def code_names(
    client: SDMXProgressiveClient, flow_id: str, agency: str, dimension: str
) -> dict[str, str]:
    """Every code of a dimension's codelist with its name. Raises ValueError if unavailable."""
    result = await client.get_dimension_codes(
        dataflow_id=flow_id, dimension_id=dimension, agency_id=agency
    )
    if result.get("error"):
        raise ValueError(str(result["error"]))
    return {c["id"]: c["name"] for c in result.get("codes", [])}


async def describe_data(
    client: SDMXProgressiveClient,
    dataflow_id: str,
    dimension: str | None = None,
    search: str | None = None,
) -> dict[str, Any]:
    """The longer version: code names, one dimension in full, attributes, description."""
    agency, flow_id = split_flow_id(client, dataflow_id)
    try:
        overview = await client.get_dataflow_overview(flow_id, agency)
        structure = await client.get_structure_summary(dataflow_id=flow_id, agency_id=agency)
        available = await available_codes(client, flow_id, agency)
    except (httpx.HTTPError, ValueError) as exc:
        return {"id": dataflow_id, "next": "Error: " + str(exc)[:200]}
    dims = [
        d for d in sorted(structure.dimensions, key=lambda d: d.position)
        if d.type != "TimeDimension"
    ]  # fmt: skip
    with_data = available["codes"] if available else {}
    if dimension and dimension not in [d.id for d in dims]:
        return {
            "id": dataflow_id,
            "next": "Error: no dimension " + dimension + "; the dimensions are "
            + ", ".join(d.id for d in dims) + ".",
        }  # fmt: skip

    async def describe(dim: Any) -> dict[str, Any]:
        entry: dict[str, Any] = {"id": dim.id}
        usable = with_data.get(dim.id)
        limit = MAX_LISTED_CODES if dimension else MAX_INLINE_NAMES
        if usable is not None:
            entry["codes_with_data"] = len(usable)
            if len(usable) > limit and not (dimension and search):
                return entry
        try:
            names = await code_names(client, flow_id, agency, dim.id)
        except (httpx.HTTPError, ValueError):
            if usable is not None:
                entry["codes"] = " ".join(usable)
            entry["note"] = "names could not be read; try again"
            return entry
        entry["codes_in_codelist"] = len(names)
        pool = {c: names.get(c, "") for c in usable} if usable is not None else names
        if dimension and search:
            wanted = [plain(part).split() for part in search.split(";") if part.strip()]
            pool = {
                c: n for c, n in pool.items()
                if any(all(word in plain(c + " " + n) for word in words) for words in wanted)
            }  # fmt: skip
            entry["matching"] = len(pool)
        if len(pool) <= limit:
            entry["codes"] = pool
        return entry

    chosen = [d for d in dims if not dimension or d.id == dimension]
    described = await asyncio.gather(*(describe(d) for d in chosen))
    hints = []
    if any("codes" not in d for d in described):
        hints.append(
            "Too many codes to list: narrow with search."
            if dimension
            else "Dimensions without codes have many: ask with dimension, and search to narrow."
        )
    out: dict[str, Any] = {
        "id": dataflow_id,
        "name": overview.name,
        "period": available["period"] if available else None,
        "dimensions": described,
    }
    if not available:
        hints.append("This provider does not say which codes have data.")
    elif not available["confirmed"]:
        hints.append("Codes are those the provider allows; not all have data.")
    if not dimension:
        out["description"] = (overview.description or "")[:600] or None
        out["version"] = overview.version
        out["observations"] = available["observations"] if available else None
        out["attributes"] = " ".join(a["id"] for a in structure.attributes) or None
        if SDMX_ENDPOINTS.get(client.endpoint_key, {}).get("metadata"):
            hints.append(METHODOLOGY_HINT)
    out["next"] = " ".join(hints) or None
    return out


async def read_filters(
    client: SDMXProgressiveClient,
    flow_id: str,
    agency: str,
    filters: dict[str, str],
) -> tuple[dict[str, str], list[str], list[str]]:
    """Turn names in filters into codes: (filters, how each was read, problems).

    Only an exact name counts, ignoring case, accents and punctuation. Anything
    else is a problem that lists the near matches, never a guess.
    """
    read: dict[str, str] = {}
    notes: list[str] = []
    problems: list[str] = []
    for dim, value in filters.items():
        if not value:
            continue
        try:
            names = await code_names(client, flow_id, agency, dim)
        except (httpx.HTTPError, ValueError):
            read[dim] = value
            continue
        tokens = [value] if plain(value) in map(plain, names.values()) else value.split("+")
        codes = []

        def near(wanted: str, pool: Any, names: dict[str, str] = names) -> list[str]:
            words = wanted.split()
            texts = {c: plain(c + " " + names.get(c, "")) for c in pool}
            return [c for c, text in texts.items() if words and all(w in text for w in words)]

        def named(codes: list[str], names: dict[str, str] = names) -> str:
            some = ", 10 of " + str(len(codes)) if len(codes) > 10 else ""
            listed = ", ".join(c + " (" + names.get(c, "") + ")" for c in codes[:10])
            return some + ": " + listed + "."

        for token in (t.strip() for t in tokens):
            if token in names:
                codes.append(token)
                continue
            wanted = plain(token)
            same = [c for c, n in names.items() if wanted in (plain(c), plain(n))]
            available = await available_codes(client, flow_id, agency) if same else None
            usable = available["codes"].get(dim, []) if available else []
            same = [c for c in same if c in usable] or same
            if len(same) == 1:
                alike = [] if same[0] in usable else near(wanted, usable)
                if alike:
                    # "Micronesia" names a region; the country with data is
                    # "Micronesia, Federated State of".
                    problems.append(
                        "'" + token + "' is " + same[0] + " in " + dim
                        + ", which has no data here. Similar names with data" + named(alike)
                    )  # fmt: skip
                    continue
                codes.append(same[0])
                notes.append(
                    "Read " + dim + " '" + token + "' as " + same[0] + " (" + names[same[0]] + ")."
                )
                continue
            alike = same or near(wanted, names)
            problems.append(
                "'" + token + "' is not a code or the exact name of one in " + dim
                + (". Near matches" + named(alike) if alike else ".")
            )  # fmt: skip
        read[dim] = "+".join(dict.fromkeys(codes))
    return read, notes, problems


async def explain_empty(
    client: SDMXProgressiveClient,
    flow_id: str,
    agency: str,
    filters: dict[str, str],
    latest_codes: Callable[[dict[str, str]], Awaitable[dict[str, set[str]] | None]],
    has_period: bool = False,
) -> list[str]:
    """Which filter, or the period, leaves a query without data.

    ``latest_codes`` runs the data query for some filters with one observation
    per series and returns the codes found by column. It is used instead of the
    availability service, which can take ten times as long on a wide dataflow
    (SPC's SDG dataflows) and which some providers lack.
    """
    filters = {d: v for d, v in filters.items() if v}
    try:
        whole = await asyncio.wait_for(available_codes(client, flow_id, agency), 10)
    except TimeoutError:
        whole = None
    if whole:
        unused = {
            d: v for d, v in filters.items()
            if d in whole["codes"] and not set(v.split("+")) & set(whole["codes"][d])
        }  # fmt: skip
        if unused:
            return [
                d + "=" + v + " has no data in this dataflow. With data: "
                + list_or_count(whole["codes"][d]) + "."
                for d, v in unused.items()
            ]  # fmt: skip
    if has_period:
        found = await latest_codes(filters)
        if found:
            return [
                "These filters do have data, the latest for " + max(found["TIME_PERIOD"])
                + ": the period asked for is the cause."
            ]  # fmt: skip
    if SDMX_ENDPOINTS.get(client.endpoint_key, {}).get("search_details", MAX_DETAILED) < 2:
        return []  # a provider that limits requests
    dims = list(filters)[:8]
    # Side by side, and whatever is known in time is used.
    tasks = [
        asyncio.create_task(latest_codes({k: v for k, v in filters.items() if k != d}))
        for d in dims
    ]
    try:
        await asyncio.wait(tasks, timeout=EXPLAIN_TIMEOUT_S)
    finally:
        for task in tasks:
            task.cancel()
        results = await asyncio.gather(*tasks, return_exceptions=True)
    causes = [
        d + "=" + filters[d] + " has no data with the other filters. With data there: "
        + list_or_count(sorted(found[d])) + "."
        for d, found in zip(dims, results, strict=True)
        if isinstance(found, dict) and found.get(d)
    ]  # fmt: skip
    if causes or any(not isinstance(r, dict) for r in results):
        return causes
    return ["No single filter is the cause: at least two must change."]
