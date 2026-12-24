"""
Bounded observation retrieval with provenance attached.

Models read figures off probe samples whether or not the gateway means them to,
and then report a stale period or drop the source. get_observations returns the
figures a question needs together with what makes them quotable: labels, period,
unit, status flags, warnings about ambiguous queries, and a finished citation
with a link that reopens the same query. No option returns values without it.
"""

from __future__ import annotations

import asyncio
import csv
import io
import re
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from urllib.parse import urlencode

from config import SDMX_ENDPOINTS
from tools.find_data import explain_empty, read_filters
from tools.sdmx_tools import data_flow_ref

if TYPE_CHECKING:
    from sdmx_progressive_client import SDMXProgressiveClient

MAX_ROWS = 500
MAX_CELL_CHARS = 200
EXPLAIN_TIMEOUT_S = 30.0
STALE_YEARS = 4
_CODES = re.compile(r"[A-Za-z0-9_@$\-]+(\+[A-Za-z0-9_@$\-]+)*")
_PERIOD = re.compile(r"[0-9A-Za-z:\-]+")
_LABELLED = re.compile(r"([A-Za-z0-9_@$\-]+): (.+)", re.DOTALL)
_TIME = "TIME_PERIOD"
_VALUE = "OBS_VALUE"
# Differences in these make values in one table incomparable.
_COMPARABILITY = ("UNIT_MEASURE", "UNIT", "UNIT_MULT", "BASE_PER", "ADJUSTMENT", "SEASONAL_ADJUST",
                  "TSEST", "TRANSFORMATION", "FREQ")  # fmt: skip


def _failure(status: str, *notes: str, data_url: str | None = None) -> dict[str, Any]:
    return {
        "status": status,
        "citation": "",
        "data_url": data_url,
        "shared": {},
        "labels": {},
        "columns": [],
        "rows": [],
        "observation_count": 0,
        "truncated": False,
        "notes": list(notes),
    }


def _number(text: str) -> int | float | str | None:
    text = text.strip()
    if text.lower() in ("", "nan", "na", "null"):
        return None
    try:
        return int(text)
    except ValueError:
        pass
    try:
        return float(text)
    except ValueError:
        return text


def _code(cell: str) -> str:
    match = _LABELLED.fullmatch(cell)
    return match.group(1) if match else cell


def error_excerpt(text: str) -> str:
    """The provider's own error message, when it sent a short plain one."""
    text = " ".join(text.split())
    return "" if not text or text.startswith("<") else text[:200]


def _read_csv(text: str) -> tuple[list[dict[str, str]], list[str]]:
    """(records, column ids); both empty when the text is not SDMx-CSV data."""
    table = [row for row in csv.reader(io.StringIO(text.lstrip("\ufeff"))) if any(row)]
    header = [h.split(":", 1)[0].strip() for h in table[0]] if table else []
    if _VALUE not in header or _TIME not in header:
        return [], []
    rows = [dict(zip(header, (c.strip() for c in row), strict=False)) for row in table[1:]]
    return rows, header


def _legend(columns: list[str], rows: list[list[Any]]) -> dict[str, dict[str, str]]:
    """Move labels that repeat down a column out of the rows, which keep the codes.

    Forty rows of the same two series otherwise spell out both names forty times.
    """
    legend: dict[str, dict[str, str]] = {}
    for i, column in enumerate(columns):
        cells = [row[i] for row in rows if row[i]]
        if column in (_TIME, _VALUE) or len(cells) < 2 * len(set(cells)):
            continue
        parts = {cell: _LABELLED.fullmatch(cell) for cell in set(cells)}
        if not all(parts.values()):
            continue
        legend[column] = {m.group(1): m.group(2) for m in parts.values() if m}
        for row in rows:
            row[i] = _code(row[i])
    return legend


def _latest(records: list[dict[str, str]]) -> str:
    return max((r[_TIME] for r in records), default="")


def _absent_codes(filters: dict[str, str], records: list[dict[str, str]]) -> dict[str, list[str]]:
    """The requested codes that no returned observation has."""
    absent = {}
    for dim, codes in filters.items():
        seen = {_code(r[dim]) for r in records if dim in r}
        missing = [c for c in codes.split("+") if c not in seen]
        if missing and (seen or not records):
            absent[dim] = missing
    return absent


async def get_observations(
    client: SDMXProgressiveClient,
    dataflow_id: str,
    filters: dict[str, str] | None,
    last_n: int | None = None,
    start_period: str | None = None,
    end_period: str | None = None,
    agency_id: str | None = None,
    max_observations: int = 100,
) -> dict[str, Any]:
    """Fetch the observations of one bounded query. Returns ObservationsResult fields."""
    if not filters:
        return _failure(
            "error", "Error: filters are required; pin at least the indicator and the area."
        )
    for period in (start_period, end_period):
        if period and not _PERIOD.fullmatch(period):
            return _failure("error", "Error: not an SDMx period: " + period)
    if last_n is None and not start_period and not end_period:
        last_n = 1
    if last_n is not None and last_n < 1:
        return _failure("error", "Error: last_n must be at least 1.")
    max_observations = max(1, min(max_observations, MAX_ROWS))

    flow_ref = await data_flow_ref(client, dataflow_id, agency_id)
    parts = flow_ref.split(",")
    agency = parts[0] if len(parts) > 1 else agency_id or client.agency_id
    flow_id = parts[1] if len(parts) > 1 else dataflow_id

    try:
        structure = await client.get_structure_summary(dataflow_id=flow_id, agency_id=agency)
    except Exception as exc:
        return _failure(
            "error", "Error: could not read the structure of " + flow_id + ": " + str(exc)[:200]
        )
    dims = [
        d.id
        for d in sorted(structure.dimensions, key=lambda d: d.position)
        if d.type != "TimeDimension"
    ]
    unknown = [name for name in filters if name not in dims]
    if unknown:
        return _failure(
            "error",
            "Error: not dimensions of " + flow_id + ": " + ", ".join(unknown)
            + ". Its dimensions are " + ", ".join(dims) + ".",
        )  # fmt: skip
    filters = {name: codes for name, codes in filters.items() if codes}
    read_as: list[str] = []
    names_read = False
    if not all(_CODES.fullmatch(codes) for codes in filters.values()):
        filters, read_as, problems = await read_filters(client, flow_id, agency, filters)
        names_read = True
        if not problems and not all(_CODES.fullmatch(codes) for codes in filters.values()):
            problems = ["filters take codes, or codes joined with '+'."]
        if problems:
            return _failure("error", *("Error: " + p for p in problems))

    params: dict[str, str] = {}
    if start_period:
        params["startPeriod"] = start_period
    if end_period:
        params["endPeriod"] = end_period
    elif last_n is not None:
        # Never sent with endPeriod: OECD takes the last N of the whole series
        # first and then finds none of them inside the period.
        params["lastNObservations"] = str(last_n)

    def flow_url(chosen: dict[str, str]) -> str:
        key = ".".join(chosen.get(d, "") for d in dims)
        return client.base_url.rstrip("/") + "/data/" + flow_ref + "/" + key

    def query_url() -> str:
        return flow_url(filters) + ("?" + urlencode(params) if params else "")

    async def latest_codes(chosen: dict[str, str]) -> dict[str, set[str]] | None:
        """Codes by column in the latest observation of each series; None if unknown."""
        status, text = await client.fetch_observations_csv(
            flow_url(chosen) + "?lastNObservations=1"
        )
        if status not in (200, 404):
            return None
        found = _read_csv(text)[0] if status == 200 else []
        return {c: {_code(r.get(c, "")) for r in found} for c in [*dims, _TIME]} if found else {}

    data_url = query_url()
    status, text = await client.fetch_observations_csv(data_url)
    records, header = _read_csv(text) if status == 200 else ([], [])
    absent = _absent_codes(filters, records)
    if absent and not names_read and status in (200, 400, 404):
        # "Fiji" is a well-formed code, so the provider simply finds nothing.
        # Codelists are read only now, so a query with valid codes costs nothing extra.
        read, notes_read, problems = await read_filters(client, flow_id, agency, filters)
        if problems and not records:
            return _failure("error", *("Error: " + p for p in problems), data_url=data_url)
        read_as = notes_read + problems
        if {k: v for k, v in read.items() if v} != filters and notes_read:
            filters = {k: v for k, v in read.items() if v}
            data_url = query_url()
            status, text = await client.fetch_observations_csv(data_url)
            records, header = _read_csv(text) if status == 200 else ([], [])
            absent = _absent_codes(filters, records)
    this_year = datetime.now(UTC).year
    if last_n is not None and not end_period and _latest(records)[:4] > str(this_year):
        # The latest N of a projection are its far end; "latest" means up to now.
        # The start keeps the answer small, with room for series that stopped early.
        beyond = _latest(records)
        now_params = {
            "startPeriod": start_period or str(this_year - last_n - 5),
            "endPeriod": str(this_year),
        }
        now_url = data_url.split("?")[0] + "?" + urlencode(now_params)
        now_status, now_text = await client.fetch_observations_csv(now_url)
        now_records, now_header = _read_csv(now_text) if now_status == 200 else ([], [])
        if now_records:
            params, data_url = now_params, now_url
            records, header = now_records, now_header
            read_as.append(
                "Projections up to " + beyond + " exist and were left out: for those, set end_period."
            )

    if status == 404 or (status == 200 and header and not records):
        try:
            causes = await asyncio.wait_for(
                explain_empty(
                    client, flow_id, agency, filters, latest_codes, bool(start_period or end_period)
                ),
                EXPLAIN_TIMEOUT_S,
            )
        except Exception:  # an explanation is a bonus; TimeoutError included
            causes = []
        return _failure(
            "empty", "No observations match this query.", *causes, *read_as, data_url=data_url
        )
    if status == 413:
        return _failure(
            "error",
            "Error: the answer is too large. Filter more dimensions or shorten the period.",
            data_url=data_url,
        )
    if status != 200:
        reason = "the provider could not be reached" if status == 0 else "HTTP " + str(status)
        excerpt = error_excerpt(text)
        return _failure(
            "error",
            "Error: " + reason + (": " + excerpt if excerpt else "")
            + ". This says nothing about whether the data exists.",
            data_url=data_url,
        )  # fmt: skip

    if not header:
        return _failure(
            "error", "Error: the provider did not answer with SDMx-CSV data.", data_url=data_url
        )

    def series(record: dict[str, str]) -> tuple[str, ...]:
        return tuple(record.get(d, "") for d in dims)

    records.sort(key=lambda r: (series(r), r[_TIME]))
    if last_n is not None:
        by_series: dict[tuple[str, ...], list[dict[str, str]]] = {}
        for record in records:
            by_series.setdefault(series(record), []).append(record)
        records = [r for rows in by_series.values() for r in rows[-last_n:]]

    notes: list[str] = list(read_as)
    if absent:
        notes.append(
            "No observations for " + "; ".join(d + " " + ", ".join(c) for d, c in absent.items())
            + ": say so, or check the codes."
        )  # fmt: skip
    last_period = {series(r): r[_TIME] for r in records}
    periods = sorted(set(last_period.values()))
    if len(periods) > 1:
        notes.append(
            "The latest period differs between series, from " + periods[0] + " to " + periods[-1]
            + ": state each value's own period."
        )  # fmt: skip

    newest = periods[-1][:4]
    if not end_period and newest.isdigit() and this_year - int(newest) >= STALE_YEARS:
        notes.append(
            "The newest value here is from " + newest + ". Another dataset may have newer ones: "
            "check the other search matches before calling this the latest."
        )  # fmt: skip

    total = len(records)
    if total > max_observations:
        kept = sorted(records, key=lambda r: r[_TIME])[-max_observations:]
        records = sorted(kept, key=lambda r: (series(r), r[_TIME]))
        notes.append(
            "Truncated: the " + str(max_observations) + " of " + str(total)
            + " observations with the most recent periods are shown. Filter more, or give the "
            "user the link for the full set."
        )  # fmt: skip

    # "Estimated population for year 2014." on every row says one thing: keep it once.
    for field in header:
        texts = {r.get(field, "").replace(r[_TIME], "<period>") for r in records}
        if len(records) > 1 and field != _TIME and len(texts) == 1 and "<period>" in min(texts):
            for r in records:
                r[field] = min(texts)

    # Everything the provider sent apart from its bookkeeping columns.
    bookkeeping = {"DATAFLOW", "STRUCTURE", "STRUCTURE_ID", "STRUCTURE_NAME", "ACTION", "KEY",
                   "TIME_FORMAT", _TIME, _VALUE}  # fmt: skip
    fields = [h for h in header if h not in bookkeeping]
    distinct = {f: {r.get(f, "") for r in records} for f in fields}
    shared = {
        f: next(iter(values))[:MAX_CELL_CHARS]
        for f, values in distinct.items()
        if len(values) == 1 and any(values)
    }
    varying = [f for f in fields if len(distinct[f]) > 1]
    varying = [f for f in varying if f in dims] + [f for f in varying if f not in dims]
    split = [f for f in varying if f in dims]
    extra = [f for f in varying if f not in dims]
    columns = [*split, _TIME, _VALUE, *extra]
    rows = [
        [_number(r[c]) if c == _VALUE else r.get(c, "")[:MAX_CELL_CHARS] for c in columns]
        for r in records
    ]

    labels = _legend(columns, rows)

    mixed = [f for f in _COMPARABILITY if len(distinct.get(f, ())) > 1]
    if mixed:
        notes.append("Values are not directly comparable: they differ in " + ", ".join(mixed) + ".")
    open_dims = [d for d in split if not filters.get(d)]
    if open_dims:
        notes.append(
            "Several series are mixed because these dimensions were not filtered: "
            + ", ".join(open_dims) + "."
        )  # fmt: skip
    scale = _code(shared.get("UNIT_MULT", ""))
    if scale not in ("", "0"):
        notes.append("Values are in units of 10^" + scale + ": state the scale with the figure.")
    missing = sum(row[len(split) + 1] is None for row in rows)
    if missing:
        notes.append(str(missing) + " of the observations have no value (null).")

    name = flow_id
    version = ""
    try:
        overview = await client.get_dataflow_overview(flow_id, agency)
        name = overview.name or flow_id
        version = overview.version if overview.version != "latest" else ""
    except Exception:
        pass
    served = re.search(r"\(([\w.]+)\)$", records[0].get("DATAFLOW", ""))
    version = served.group(1) if served else version
    provider = SDMX_ENDPOINTS.get(client.endpoint_key, {}).get("name", client.endpoint_key)
    # Built last: reading a name or leaving out projections changes the query.
    link_format = SDMX_ENDPOINTS.get(client.endpoint_key, {}).get("link_format")
    link = data_url
    if link_format:
        link += ("&" if "?" in data_url else "?") + "format=" + link_format
    citation = (
        "Source: " + provider + ", [" + name.replace("[", "(").replace("]", ")") + "](" + link
        + ") (" + agency + ":" + flow_id + (" " + version if version else "") + "), retrieved "
        + datetime.now(UTC).date().isoformat() + "."
    )  # fmt: skip
    return {
        "status": "nonempty",
        # The citation carries the link: a second copy would be paid for on every step.
        "citation": citation,
        "data_url": None,
        "shared": shared,
        "labels": labels,
        "columns": columns,
        "rows": rows,
        "observation_count": total,
        "truncated": total > len(rows),
        "notes": notes,
    }
