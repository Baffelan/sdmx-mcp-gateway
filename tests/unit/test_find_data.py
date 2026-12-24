"""The core listing's search, description, name reading and empty-query explanation."""

import asyncio
from types import SimpleNamespace

import httpx
import pytest

from sdmx_progressive_client import SDMXProgressiveClient
from tools import find_data as fd
from tools import observations
from tools.observations import get_observations
from ttl_cache import TtlCache

NAMES = {
    "FREQ": {"A": "Annual", "M": "Monthly"},
    "GEO": {
        "FJ": "Fiji",
        "CI": "Côte d'Ivoire",
        "MIC": "Micronesia",
        "FM": "Micronesia, Federated State of",
        "T1": "Total",
        "T2": "Total",
    },
}
# Every pair with data: monthly for Fiji only.
DATA = {("A", "FJ"), ("A", "FM"), ("A", "CI"), ("M", "FJ")}


class FakeClient:
    endpoint_key = "SPC"
    agency_id = "SPC"
    base_url = "https://stats.example.org/rest"

    def __init__(self, flows=()):
        self._cache = TtlCache(100)
        self.flows = list(flows)
        self.queries = []

    async def discover_dataflows(self, **_):
        return self.flows

    async def resolve_dataflow_agency(self, *_, **__):
        return "SPC"

    async def get_dataflow_overview(self, *_, **__):
        return SimpleNamespace(name="Prices", description="About prices", version="1.0")

    async def get_structure_summary(self, **_):
        dims = [
            SimpleNamespace(id=d, position=i, type="Dimension") for i, d in enumerate(NAMES, 1)
        ]
        dims.append(SimpleNamespace(id="TIME_PERIOD", position=9, type="TimeDimension"))
        return SimpleNamespace(dimensions=dims, attributes=[{"id": "UNIT"}])

    async def get_dimension_codes(self, dimension_id, **_):
        return {"codes": [{"id": c, "name": n} for c, n in NAMES[dimension_id].items()]}

    async def fetch_observations_csv(self, url):
        self.queries.append(url)
        freq, geo = url.split("/")[-1].split("?")[0].split(".")
        rows = [
            f + "," + g + ",2024,1"
            for f, g in sorted(DATA)
            if (not freq or f in freq.split("+")) and (not geo or g in geo.split("+"))
        ]
        return (200, "\n".join(["FREQ,GEO,TIME_PERIOD,OBS_VALUE", *rows])) if rows else (404, "")


@pytest.fixture(autouse=True)
def availability(monkeypatch):
    async def fake(client, flow_id, filters=None, agency_id=None):
        filters = filters or {}
        found = {
            pair for pair in DATA
            if all(pair[i] in filters.get(d, pair[i]).split("+") for i, d in enumerate(NAMES))
        }  # fmt: skip
        keys = {d: sorted({pair[i] for pair in found}) for i, d in enumerate(NAMES)}
        return {
            "has_constraint": True,
            "constraint_type": "Actual",
            "observation_count": len(found),
            "cube_regions": [{"included": True, "keys": keys}],
            "time_range": {"start": "2020-01-01", "end": "2024-12-31"} if found else None,
        }

    monkeypatch.setattr(fd, "get_data_availability", fake)


def _flow(flow_id, name, description="", agency="SPC"):
    return {"id": flow_id, "name": name, "description": description, "agency": agency}


async def test_a_search_answers_with_the_codes_needed_for_a_query():
    result = await fd.find_data(FakeClient([_flow("DF_CPI", "Consumer Price Index")]), "CPI")
    assert result["dataflows"] == [
        {
            "id": "DF_CPI",
            "name": "Consumer Price Index",
            "dimensions": {"FREQ": "A M", "GEO": "CI FJ FM"},
            "period": "2020 to 2024",
        }
    ]


async def test_each_topic_gets_its_best_match_first():
    flows = [
        _flow("DF_EMPLOYED", "Employed population by education, occupation and sector"),
        _flow("DF_SDG", "Goal 08 - Decent Work and Economic Growth", "All of the population"),
        _flow("DF_PROJ", "Population projections"),
        _flow("DF_CPI", "Consumer Price Index"),
        *(_flow("DF_" + str(i), "Something else") for i in range(40)),
    ]
    result = await fd.find_data(FakeClient(flows), ["consumer price", "population"])
    assert [f["id"] for f in result["dataflows"]][:2] == ["DF_CPI", "DF_PROJ"]
    ranked = [f["id"] for _, _, f in fd.rank_dataflows(flows, "population growth")]
    assert "DF_PROJ" in ranked[:2]


async def test_an_owner_other_than_the_provider_is_part_of_the_id():
    client = FakeClient([_flow("DF_X", "Prices", agency="OECD.SDD")])
    result = await fd.find_data(client, "prices")
    assert result["dataflows"][0]["id"] == "OECD.SDD,DF_X"


async def test_a_dataflow_without_details_is_still_listed(monkeypatch):
    client = FakeClient([_flow("DF_X", "Prices")])
    monkeypatch.setattr(client, "get_structure_summary", _raises)
    result = await fd.find_data(client, "prices")
    assert result["dataflows"] == [{"id": "DF_X", "name": "Prices"}]


async def _raises(**_):
    raise httpx.ConnectError("down")


def test_a_code_list_is_complete_or_counted():
    assert fd.list_or_count(["A", "B"]) == "A B"
    assert fd.list_or_count(["CODE" + str(i) for i in range(161)]) == "161 codes"


async def test_describe_says_how_many_codes_lack_data():
    result = await fd.describe_data(FakeClient(), "DF_X")
    geo = result["dimensions"][1]
    assert (geo["codes_with_data"], geo["codes_in_codelist"]) == (3, 6)
    assert geo["codes"]["FJ"] == "Fiji"
    unknown = await fd.describe_data(FakeClient(), "DF_X", dimension="COUNTRY")
    assert "FREQ, GEO" in unknown["next"]


async def test_several_names_are_looked_up_in_one_call():
    """Models made one call per country: six in one turn."""
    result = await fd.describe_data(FakeClient(), "DF_X", dimension="GEO", search="fiji; micronesia")
    assert set(result["dimensions"][0]["codes"]) == {"FJ", "FM"}
    one = await fd.describe_data(FakeClient(), "DF_X", dimension="GEO", search="fiji")
    assert set(one["dimensions"][0]["codes"].values()) == {"Fiji"}


@pytest.mark.parametrize("name", ["Fiji", "fiji", "fj"])
async def test_an_exact_name_is_read_and_the_reading_is_reported(name):
    client = FakeClient()
    result = await get_observations(client, "DF_X", {"FREQ": "A", "GEO": name})
    assert result["status"] == "nonempty"
    assert client.queries[-1].endswith("/A.FJ?lastNObservations=1")
    assert "Read GEO '" + name + "' as FJ (Fiji)." in result["notes"]


async def test_accents_and_punctuation_do_not_matter():
    result = await get_observations(FakeClient(), "DF_X", {"FREQ": "A", "GEO": "Cote d'Ivoire"})
    assert result["rows"] == [["2024", 1]]


async def test_valid_codes_cost_one_request():
    client = FakeClient()
    await get_observations(client, "DF_X", {"FREQ": "A", "GEO": "FJ"})
    assert len(client.queries) == 1


async def test_a_name_mixed_with_codes_is_not_dropped_silently():
    """The provider answers for FJ and ignores the rest, which looked complete."""
    result = await get_observations(
        FakeClient(), "DF_X", {"FREQ": "A", "GEO": "FJ+Micronesia, Federated State of"}
    )
    assert [row[0] for row in result["rows"]] == ["FJ", "FM"]
    result = await get_observations(FakeClient(), "DF_X", {"FREQ": "A", "GEO": "FJ+Tahiti"})
    assert any("'Tahiti' is not a code" in n for n in result["notes"])


async def test_a_code_without_data_is_reported_next_to_those_with_data():
    result = await get_observations(FakeClient(), "DF_X", {"FREQ": "M", "GEO": "FJ+FM"})
    assert any(n.startswith("No observations for GEO FM") for n in result["notes"])


async def test_a_name_with_no_data_points_to_similar_names_instead_of_guessing():
    result = await get_observations(FakeClient(), "DF_X", {"FREQ": "A", "GEO": "Micronesia"})
    assert result["status"] == "error"
    assert "FM (Micronesia, Federated State of)" in result["notes"][0]


async def test_a_name_shared_by_two_codes_is_not_guessed():
    result = await get_observations(FakeClient(), "DF_X", {"FREQ": "A", "GEO": "Total"})
    assert result["status"] == "error"
    assert "T1 (Total), T2 (Total)" in result["notes"][0]


async def test_an_empty_answer_names_the_filter_that_caused_it():
    result = await get_observations(FakeClient(), "DF_X", {"FREQ": "M", "GEO": "FM"})
    assert result["status"] == "empty"
    assert "FREQ=M has no data with the other filters. With data there: A." in result["notes"]
    result = await get_observations(FakeClient(), "DF_X", {"FREQ": "A", "GEO": "MIC"})
    assert "GEO=MIC has no data in this dataflow. With data: CI FJ FM." in result["notes"]


async def test_an_empty_answer_can_blame_the_period():
    client = FakeClient()
    quick = client.fetch_observations_csv

    async def nothing_then(url):
        return (404, "") if "startPeriod" in url else await quick(url)

    client.fetch_observations_csv = nothing_then
    result = await get_observations(
        client, "DF_X", {"FREQ": "A", "GEO": "FJ"}, start_period="1990", end_period="1995"
    )
    assert "These filters do have data, the latest for 2024" in result["notes"][1]


async def test_every_code_of_a_long_codelist_is_returned_and_counted(respx_mock):
    """It stopped at 50 codes and reported 50 as the total."""
    codes = "".join('<str:Code id="C' + str(i) + '"/>' for i in range(161))
    respx_mock.get("https://x.org/rest/codelist/A/CL/1.0").respond(
        text='<m xmlns:str="http://www.sdmx.org/resources/sdmxml/schemas/v2_1/structure">'
        + codes + "</m>"
    )  # fmt: skip
    client = SDMXProgressiveClient(base_url="https://x.org/rest", agency_id="A")
    dim = SimpleNamespace(
        id="ITEM", type="Dimension", position=1,
        codelist_ref={"id": "CL", "agency": "A", "version": "1.0"},
    )  # fmt: skip

    async def summary(*_, **__):
        return SimpleNamespace(dimensions=[dim], key_family=["ITEM"])

    client.get_structure_summary = summary
    result = await client.get_dimension_codes("DF", "ITEM")
    assert result["total_codes"] == 161
    assert (await client.get_dimension_codes("DF", "ITEM"))["total_codes"] == 161
    assert respx_mock.calls.call_count == 1


async def test_weak_matches_are_counted_and_shown_on_request():
    flows = [
        _flow("DF_CPI", "Consumer Price Index"),
        _flow("DF_OCEAN", "Ocean Health Index of all things in the wide blue sea"),
        *(_flow("DF_" + str(i), "Something else") for i in range(40)),
    ]
    result = await fd.find_data(FakeClient(flows), "consumer price index")
    assert [f["id"] for f in result["dataflows"]] == ["DF_CPI"]
    assert (result["total"], result["next"][:22]) == (2, "1 weaker matches: set ")
    result = await fd.find_data(FakeClient(flows), "consumer price index", limit=5)
    assert len(result["dataflows"]) == 2


async def test_the_latest_of_a_projection_is_the_present():
    """last_n=5 on population projections used to answer with 2046 to 2050."""

    async def projections(url):
        rows = ["A,FJ,2024,1", "A,FJ,2025,2"] if "endPeriod" in url else ["A,FJ,2150,9"]
        return 200, "\n".join(["FREQ,GEO,TIME_PERIOD,OBS_VALUE", *rows])

    client = FakeClient()
    client.fetch_observations_csv = projections
    result = await get_observations(client, "DF_X", {"FREQ": "A", "GEO": "FJ"}, last_n=1)
    assert result["rows"] == [["2025", 2]]
    assert any("Projections up to 2150" in n for n in result["notes"])
    assert "endPeriod=" in result["citation"]


async def test_a_comment_that_only_repeats_the_period_is_given_once():
    async def commented(_url):
        rows = ["A,FJ,2024,1,Estimate for 2024.", "A,FJ,2025,2,Estimate for 2025."]
        return 200, "\n".join(["FREQ,GEO,TIME_PERIOD,OBS_VALUE,OBS_COMMENT", *rows])

    client = FakeClient()
    client.fetch_observations_csv = commented
    result = await get_observations(client, "DF_X", {"FREQ": "A", "GEO": "FJ"}, last_n=2)
    assert result["shared"]["OBS_COMMENT"] == "Estimate for <period>."
    assert result["rows"] == [["2024", 1], ["2025", 2]]


async def test_a_slow_explanation_does_not_hold_up_the_answer(monkeypatch):
    async def slow(*_, **__):
        await asyncio.sleep(30)

    monkeypatch.setattr(observations, "EXPLAIN_TIMEOUT_S", 0.01)
    monkeypatch.setattr(observations, "explain_empty", slow)
    result = await get_observations(FakeClient(), "DF_X", {"FREQ": "M", "GEO": "FM"})
    assert result["status"] == "empty"


async def test_a_dataflow_about_the_subject_is_listed_even_if_only_its_description_says_so():
    """Cutting it hid newer unemployment figures: models reported 2019 when 2023 existed."""
    flows = [
        _flow("DF_EMPRATES", "Labour force participation rates and unemployment rates"),
        _flow("DF_CURRENCIES", "Currency exchange rates"),
        _flow("DF_SDG_08", "Goal 08 - Decent Work and Economic Growth", "Includes unemployment"),
        *(_flow("DF_" + str(i), "Something else") for i in range(40)),
    ]
    result = await fd.find_data(FakeClient(flows), "unemployment rate")
    ids = [f["id"] for f in result["dataflows"]]
    assert ids[0] == "DF_EMPRATES"
    assert "DF_SDG_08" in ids


async def test_a_wide_dataflow_gives_its_dimension_names_and_period(monkeypatch):
    monkeypatch.setattr(fd, "WIDE_CHARS", 1)
    flows = [_flow("DF_A", "Prices"), _flow("DF_B", "Prices of other things")]
    result = await fd.find_data(FakeClient(flows), "prices")
    second = result["dataflows"][1]
    assert (second["dimensions"], second["period"]) == ("FREQ GEO", "2020 to 2024")


async def test_labels_repeated_down_the_rows_move_to_a_legend():
    async def two_series(_url):
        rows = [
            "A,FJ: Fiji," + str(year) + ",1," + status
            for year in range(2020, 2024)
            for status in ["E: Estimated" if year == 2023 else "A: Normal value"]
        ] + ["A,FM: Micronesia," + str(year) + ",2,A: Normal value" for year in range(2020, 2024)]
        return 200, "\n".join(["FREQ,GEO,TIME_PERIOD,OBS_VALUE,OBS_STATUS", *rows])

    client = FakeClient()
    client.fetch_observations_csv = two_series
    result = await get_observations(client, "DF_X", {"FREQ": "A", "GEO": "FJ+FM"}, last_n=4)
    assert result["labels"]["GEO"] == {"FJ": "Fiji", "FM": "Micronesia"}
    assert result["rows"][3] == ["FJ", "2023", 1, "E"]
    assert not any("No observations for" in n for n in result["notes"])


async def test_an_empty_codelist_is_not_an_answer(respx_mock):
    route = respx_mock.get("https://x.org/rest/codelist/A/CL/1.0").respond(text="<m/>")
    client = SDMXProgressiveClient(base_url="https://x.org/rest", agency_id="A")
    dim = SimpleNamespace(
        id="ITEM", type="Dimension", position=1,
        codelist_ref={"id": "CL", "agency": "A", "version": "1.0"},
    )  # fmt: skip

    async def summary(*_, **__):
        return SimpleNamespace(dimensions=[dim], key_family=["ITEM"])

    client.get_structure_summary = summary
    assert "without codes" in (await client.get_dimension_codes("DF", "ITEM"))["error"]
    await client.get_dimension_codes("DF", "ITEM")
    assert route.call_count == 2


async def test_old_latest_values_point_to_the_other_matches():
    async def old(_url):
        return 200, "FREQ,GEO,TIME_PERIOD,OBS_VALUE\nA,FJ,2016,5"

    client = FakeClient()
    client.fetch_observations_csv = old
    result = await get_observations(client, "DF_X", {"FREQ": "A", "GEO": "FJ"})
    assert any("newest value here is from 2016" in n for n in result["notes"])
    result = await get_observations(client, "DF_X", {"FREQ": "A", "GEO": "FJ"}, end_period="2017")
    assert not any("newest value" in n for n in result["notes"])


async def test_a_partly_finished_explanation_is_still_given(monkeypatch):
    """On a wide dataflow some checks take too long; the finished ones are enough."""
    client = FakeClient()
    quick = client.fetch_observations_csv

    async def uneven(url):
        if "/M.?" in url:
            await asyncio.sleep(30)
        return await quick(url)

    client.fetch_observations_csv = uneven
    monkeypatch.setattr(fd, "EXPLAIN_TIMEOUT_S", 0.05)
    result = await get_observations(client, "DF_X", {"FREQ": "M", "GEO": "FM"})
    assert "FREQ=M has no data with the other filters. With data there: A." in result["notes"]
