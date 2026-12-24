"""get_observations: figures always come with their source, period and units."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
import respx

from sdmx_progressive_client import SDMXProgressiveClient
from tools.observations import get_observations

HEADER = (
    "DATAFLOW,FREQ: Frequency,GEO: Country,INDICATOR: Indicator,TIME_PERIOD: Time,OBS_VALUE,"
    "OBS_STATUS: Observation Status,UNIT_MEASURE: Unit of measure,UNIT_MULT: Unit multiplier\n"
)


def _row(geo="FJ: Fiji", period="2026-11", value="123.2", status="", unit="INDEX: index", mult=""):
    return ",".join(
        ["SPC:DF_CPI(3.2)", "M: Monthly", geo, "IDX: Index", period, value, status, unit, mult]
    )


def _client(csv_text="", status=200):
    client = MagicMock(spec=SDMXProgressiveClient)
    client.endpoint_key = "SPC"
    client.agency_id = "SPC"
    client.base_url = "https://stats.example.org/rest"
    client.resolve_dataflow_agency = AsyncMock(return_value="SPC")
    client.get_dataflow_overview = AsyncMock(
        return_value=SimpleNamespace(name="Consumer Price Index", agency="SPC", version="3.2")
    )
    dims = ["FREQ", "GEO", "INDICATOR", "TIME_PERIOD"]
    client.get_structure_summary = AsyncMock(
        return_value=SimpleNamespace(
            dimensions=[
                SimpleNamespace(
                    id=d,
                    position=i + 1,
                    type="TimeDimension" if d == "TIME_PERIOD" else "Dimension",
                )
                for i, d in enumerate(dims)
            ]
        )
    )
    client.fetch_observations_csv = AsyncMock(return_value=(status, csv_text))
    client.get_dimension_codes = AsyncMock(return_value={"error": "no codelist"})
    return client


FIJI = {"FREQ": "M", "GEO": "FJ", "INDICATOR": "IDX"}


async def test_latest_value_carries_labels_period_unit_and_a_source_link():
    client = _client(HEADER + _row())
    result = await get_observations(client, "DF_CPI", FIJI)

    assert result["status"] == "nonempty"
    assert result["columns"] == ["TIME_PERIOD", "OBS_VALUE"]
    assert result["rows"] == [["2026-11", 123.2]]
    assert result["shared"]["GEO"] == "FJ: Fiji"
    assert result["shared"]["UNIT_MEASURE"] == "INDEX: index"
    link = "https://stats.example.org/rest/data/SPC,DF_CPI/M.FJ.IDX?lastNObservations=1"
    assert link in result["citation"]
    assert result["data_url"] is None  # the link is given once, in the citation
    for part in ("Consumer Price Index", "DF_CPI", "3.2", "retrieved"):
        assert part in result["citation"]


async def test_a_value_is_never_returned_without_a_citation():
    client = _client(HEADER + _row())
    client.get_dataflow_overview = AsyncMock(side_effect=RuntimeError("metadata down"))
    result = await get_observations(client, "DF_CPI", FIJI)
    assert result["rows"]
    assert "DF_CPI" in result["citation"]
    assert "https://stats.example.org/rest/data/SPC,DF_CPI/M.FJ.IDX" in result["citation"]


async def test_an_unknown_filter_is_refused_instead_of_silently_widening_the_query():
    client = _client(HEADER + _row())
    result = await get_observations(client, "DF_CPI", {"COUNTRY": "FJ"})
    assert result["status"] == "error"
    assert "COUNTRY" in result["notes"][0]
    assert "GEO" in result["notes"][0]
    client.fetch_observations_csv.assert_not_called()


async def test_filters_are_required():
    client = _client()
    result = await get_observations(client, "DF_CPI", {})
    assert result["status"] == "error"
    client.fetch_observations_csv.assert_not_called()


@pytest.mark.parametrize("code", ["FJ/../x", "FJ?x=1", "FJ.WS", "FJ#", "*"])
async def test_a_filter_code_cannot_change_the_url_structure(code):
    client = _client()
    result = await get_observations(client, "DF_CPI", {"GEO": code})
    assert result["status"] == "error"
    client.fetch_observations_csv.assert_not_called()


async def test_last_n_is_not_sent_with_an_end_period_but_applied_here():
    """OECD answers 404 to lastNObservations with endPeriod although data exists."""
    rows = [_row(period=p, value=v) for p, v in [("2025-01", "1"), ("2025-03", "3"), ("2025-02", "2")]]
    client = _client(HEADER + "\n".join(rows))
    result = await get_observations(
        client, "DF_CPI", FIJI, last_n=1, start_period="2025-01", end_period="2025-03"
    )
    url = client.fetch_observations_csv.call_args.args[0]
    assert "lastNObservations" not in url
    assert "endPeriod=2025-03" in url
    assert result["rows"] == [["2025-03", 3]]


async def test_a_period_range_returns_every_observation_oldest_first():
    rows = [_row(period="2026-02", value="2"), _row(period="2026-01", value="1")]
    client = _client(HEADER + "\n".join(rows))
    result = await get_observations(client, "DF_CPI", FIJI, start_period="2026-01")
    assert "lastNObservations" not in client.fetch_observations_csv.call_args.args[0]
    assert result["rows"] == [["2026-01", 1], ["2026-02", 2]]


async def test_series_ending_in_different_periods_are_flagged():
    rows = [_row(), _row(geo="TV: Tuvalu", period="2017-05", value="24")]
    client = _client(HEADER + "\n".join(rows))
    result = await get_observations(client, "DF_CPI", {"FREQ": "M", "GEO": "FJ+TV"})
    assert result["columns"][0] == "GEO"
    assert any("2017-05" in n and "2026-11" in n for n in result["notes"])


async def test_mixed_units_and_unfiltered_dimensions_are_flagged():
    rows = [_row(), _row(geo="WS: Samoa", unit="PERCENT: Percent")]
    client = _client(HEADER + "\n".join(rows))
    result = await get_observations(client, "DF_CPI", {"FREQ": "M"})
    assert any("UNIT_MEASURE" in n for n in result["notes"])
    assert any("GEO" in n and "not filtered" in n for n in result["notes"])


async def test_a_scale_other_than_units_is_spelled_out():
    client = _client(HEADER + _row(mult="3: Thousands"))
    result = await get_observations(client, "DF_CPI", FIJI)
    assert any("10^3" in n for n in result["notes"])


async def test_missing_values_are_null_and_flagged():
    client = _client(HEADER + _row(value="NaN"))
    result = await get_observations(client, "DF_CPI", FIJI)
    assert result["rows"] == [["2026-11", None]]
    assert any("no value" in n for n in result["notes"])


async def test_truncation_keeps_the_most_recent_periods_and_says_so():
    rows = [_row(period="20" + str(y), value=str(y)) for y in range(10, 20)]
    client = _client(HEADER + "\n".join(rows))
    result = await get_observations(
        client, "DF_CPI", FIJI, start_period="2010", max_observations=3
    )
    assert [r[0] for r in result["rows"]] == ["2017", "2018", "2019"]
    assert result["observation_count"] == 10
    assert result["truncated"] is True
    assert any("3 of 10" in n for n in result["notes"])


async def test_codes_without_labels_are_kept_as_they_come():
    csv_text = "KEY,FREQ,GEO,INDICATOR,TIME_PERIOD,OBS_VALUE\nX,M,FJ,IDX,2026-11,1.5\n"
    result = await get_observations(_client(csv_text), "DF_CPI", FIJI)
    assert result["rows"] == [["2026-11", 1.5]]
    assert result["shared"]["GEO"] == "FJ"
    assert "KEY" not in result["shared"]


@pytest.mark.parametrize(
    "status,text,expected",
    [
        (404, "NoRecordsFound", "empty"),
        (0, "", "error"),
        (429, "slow down", "error"),
        (200, "<html>maintenance</html>", "error"),
        (413, "", "error"),
        (200, HEADER, "empty"),
    ],
)
async def test_outcomes_without_data_have_no_citation(status, text, expected):
    result = await get_observations(_client(text, status), "DF_CPI", FIJI)
    assert result["status"] == expected
    assert result["rows"] == []
    assert result["citation"] == ""
    assert result["notes"]


async def test_provider_error_text_reaches_the_caller():
    client = _client("Not enough key values in query, expecting 9 got 8", 403)
    result = await get_observations(client, "DF_CPI", FIJI)
    assert any("expecting 9 got 8" in n for n in result["notes"])


@respx.mock
async def test_oversized_answers_are_cut_off_while_downloading(monkeypatch):
    monkeypatch.setattr("sdmx_progressive_client.MAX_OBSERVATIONS_BYTES", 10)
    respx.get("https://x.example/rest/data/F/A").respond(200, text="x" * 50)
    client = SDMXProgressiveClient(base_url="https://x.example/rest", agency_id="A")
    assert (await client.fetch_observations_csv("https://x.example/rest/data/F/A"))[0] == 413


@respx.mock
async def test_a_provider_without_standard_csv_is_retried_as_text_csv():
    route = respx.get("https://x.example/rest/data/F/A")
    route.side_effect = [httpx.Response(406), httpx.Response(200, text="OBS_VALUE\n1\n")]
    client = SDMXProgressiveClient(base_url="https://x.example/rest", agency_id="A")
    status, text = await client.fetch_observations_csv("https://x.example/rest/data/F/A")
    assert (status, text) == (200, "OBS_VALUE\n1\n")
    assert route.calls[1].request.headers["accept"] == "text/csv"
