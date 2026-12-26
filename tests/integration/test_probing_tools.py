"""Integration tests for query probing tools."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from sdmx_progressive_client import DataStructureSummary, DimensionInfo, SDMXProgressiveClient

SAMPLE_CSV_NONEMPTY = (
    "DATAFLOW,FREQ,GEO_PICT,INDICATOR,TIME_PERIOD,OBS_VALUE\n"
    "SPC:DF_KAVA(3.0),A,FJ,KAVA_PROD,2020,1234\n"
    "SPC:DF_KAVA(3.0),A,FJ,KAVA_PROD,2021,1456\n"
    "SPC:DF_KAVA(3.0),A,TO,KAVA_PROD,2020,789\n"
)

SAMPLE_CSV_EMPTY = "DATAFLOW,FREQ,GEO_PICT,INDICATOR,TIME_PERIOD,OBS_VALUE\n"

AVAILABLECONSTRAINT_NONEMPTY = (
    '<?xml version="1.0"?>'
    '<mes:Structure xmlns:mes="http://www.sdmx.org/resources/sdmxml/schemas/v2_1/message"'
    ' xmlns:str="http://www.sdmx.org/resources/sdmxml/schemas/v2_1/structure"'
    ' xmlns:com="http://www.sdmx.org/resources/sdmxml/schemas/v2_1/common">'
    "<mes:Structures><str:Constraints>"
    '<str:ContentConstraint id="CC" type="Actual">'
    "<com:Annotations>"
    '<com:Annotation id="obs_count">'
    "<com:AnnotationTitle>794</com:AnnotationTitle>"
    "<com:AnnotationType>sdmx_metrics</com:AnnotationType>"
    "</com:Annotation>"
    "</com:Annotations>"
    '<str:CubeRegion include="true">'
    '<com:KeyValue id="FREQ"><com:Value>A</com:Value></com:KeyValue>'
    '<com:KeyValue id="GEO_PICT"><com:Value>FJ</com:Value></com:KeyValue>'
    '<com:KeyValue id="INDICATOR"><com:Value>KAVA_PROD</com:Value></com:KeyValue>'
    '<com:KeyValue id="TIME_PERIOD">'
    "<com:TimeRange>"
    '<com:StartPeriod isInclusive="true">1960-01-01T00:00:00</com:StartPeriod>'
    '<com:EndPeriod isInclusive="true">2026-02-28T00:00:00</com:EndPeriod>'
    "</com:TimeRange>"
    "</com:KeyValue>"
    "</str:CubeRegion>"
    "</str:ContentConstraint>"
    "</str:Constraints></mes:Structures></mes:Structure>"
)

AVAILABLECONSTRAINT_EMPTY = (
    '<?xml version="1.0"?>'
    '<mes:Structure xmlns:mes="http://www.sdmx.org/resources/sdmxml/schemas/v2_1/message"'
    ' xmlns:str="http://www.sdmx.org/resources/sdmxml/schemas/v2_1/structure"'
    ' xmlns:com="http://www.sdmx.org/resources/sdmxml/schemas/v2_1/common">'
    "<mes:Structures><str:Constraints>"
    '<str:ContentConstraint id="CC" type="Actual">'
    "<com:Annotations>"
    '<com:Annotation id="obs_count">'
    "<com:AnnotationTitle>0</com:AnnotationTitle>"
    "<com:AnnotationType>sdmx_metrics</com:AnnotationType>"
    "</com:Annotation>"
    "</com:Annotations>"
    '<str:CubeRegion include="true">'
    '<com:KeyValue id="TIME_PERIOD">'
    "<com:TimeRange>"
    '<com:StartPeriod isInclusive="true">9999-01-01T00:00:00</com:StartPeriod>'
    '<com:EndPeriod isInclusive="true">0001-12-31T23:59:59</com:EndPeriod>'
    "</com:TimeRange>"
    "</com:KeyValue>"
    "</str:CubeRegion>"
    "</str:ContentConstraint>"
    "</str:Constraints></mes:Structures></mes:Structure>"
)

SAMPLE_URL = (
    "https://stats-sdmx-disseminate.pacificdata.org/rest"
    "/data/DF_KAVA/A.FJ.KAVA_PROD?startPeriod=2020&endPeriod=2024"
)


class TestProbeDataUrl:
    """Test probe_data_url implementation."""

    @pytest.fixture(autouse=True)
    def clear_probe_cache(self):
        """Clear the probe cache before each test to avoid inter-test pollution."""
        from tools.probing_tools import _probe_cache
        _probe_cache.clear()
        yield
        _probe_cache.clear()

    @pytest.fixture
    def mock_client(self):
        client = MagicMock(spec=SDMXProgressiveClient)
        client.agency_id = "SPC"
        client.endpoint_key = "SPC"
        client.base_url = "https://stats-sdmx-disseminate.pacificdata.org/rest"
        return client

    def _make_availability_response(self, xml_text):
        response = MagicMock()
        response.status_code = 200
        response.content = xml_text.encode("utf-8")
        return response

    @pytest.mark.asyncio
    async def test_probe_nonempty_url(self, mock_client):
        from tools.probing_tools import probe_data_url

        mock_session = AsyncMock()
        mock_session.get = AsyncMock(
            return_value=self._make_availability_response(AVAILABLECONSTRAINT_NONEMPTY)
        )
        mock_client._get_session = AsyncMock(return_value=mock_session)
        mock_client.fetch_data_probe = AsyncMock(return_value=(200, SAMPLE_CSV_NONEMPTY))

        result = await probe_data_url(client=mock_client, data_url=SAMPLE_URL)

        assert result["status"] == "nonempty"
        assert result["observation_count"] == 794
        assert result["series_count"] == 2
        assert result["has_time_dimension"] is True
        assert result["geo_dimension_id"] == "GEO_PICT"
        assert result["query_fingerprint"].startswith("sha256:")
        assert len(result["sample_observations"]) > 0
        assert mock_client.fetch_data_probe.call_count == 1

    @pytest.mark.asyncio
    async def test_probe_empty_url(self, mock_client):
        from tools.probing_tools import probe_data_url

        mock_session = AsyncMock()
        mock_session.get = AsyncMock(
            return_value=self._make_availability_response(AVAILABLECONSTRAINT_EMPTY)
        )
        mock_client._get_session = AsyncMock(return_value=mock_session)
        mock_client.fetch_data_probe = AsyncMock(return_value=(200, SAMPLE_CSV_EMPTY))

        result = await probe_data_url(client=mock_client, data_url=SAMPLE_URL)

        assert result["status"] == "empty"
        assert result["observation_count"] == 0
        assert any("availableconstraint" in n.lower() for n in result["notes"])

    @pytest.mark.asyncio
    async def test_probe_http_error(self, mock_client):
        from tools.probing_tools import probe_data_url

        mock_client._get_session = AsyncMock(side_effect=Exception("skip availability"))
        mock_client.fetch_data_probe = AsyncMock(return_value=(500, ""))

        result = await probe_data_url(client=mock_client, data_url=SAMPLE_URL)

        assert result["status"] == "error"
        assert any("500" in n for n in result["notes"])

    @pytest.mark.asyncio
    async def test_probe_network_failure(self, mock_client):
        from tools.probing_tools import probe_data_url

        mock_client._get_session = AsyncMock(side_effect=Exception("skip availability"))
        mock_client.fetch_data_probe = AsyncMock(return_value=(0, ""))

        result = await probe_data_url(client=mock_client, data_url=SAMPLE_URL)

        assert result["status"] == "error"

    @pytest.mark.asyncio
    async def test_probe_404_empty(self, mock_client):
        from tools.probing_tools import probe_data_url

        mock_client._get_session = AsyncMock(side_effect=Exception("skip availability"))
        mock_client.fetch_data_probe = AsyncMock(return_value=(404, ""))

        result = await probe_data_url(client=mock_client, data_url=SAMPLE_URL)

        assert result["status"] == "empty"
        assert any("404" in n or "no data" in n.lower() for n in result["notes"])

    @pytest.mark.asyncio
    async def test_probe_with_structured_input(self, mock_client):
        from tools.probing_tools import probe_data_url

        mock_session = AsyncMock()
        mock_session.get = AsyncMock(
            return_value=self._make_availability_response(AVAILABLECONSTRAINT_NONEMPTY)
        )
        mock_client._get_session = AsyncMock(return_value=mock_session)
        mock_client.fetch_data_probe = AsyncMock(return_value=(200, SAMPLE_CSV_NONEMPTY))
        mock_client.get_structure_summary = AsyncMock(return_value=_make_mock_structure())

        result = await probe_data_url(
            client=mock_client,
            dataflow_id="DF_KAVA",
            filters={"FREQ": "A", "GEO_PICT": "FJ", "INDICATOR": "KAVA_PROD"},
            start_period="2020",
            end_period="2024",
        )

        assert result["status"] == "nonempty"
        mock_client.fetch_data_probe.assert_called_once()
        called_url = mock_client.fetch_data_probe.await_args.args[0]
        assert "/data/DF_KAVA/A.FJ.KAVA_PROD" in called_url

    @pytest.mark.asyncio
    async def test_probe_structured_input_uses_dsd_dimension_order(self, mock_client):
        from tools.probing_tools import probe_data_url

        mock_client._get_session = AsyncMock(side_effect=Exception("skip availability"))
        mock_client.fetch_data_probe = AsyncMock(return_value=(200, SAMPLE_CSV_NONEMPTY))
        mock_client.get_structure_summary = AsyncMock(return_value=_make_mock_structure())

        await probe_data_url(
            client=mock_client,
            dataflow_id="DF_KAVA",
            filters={"INDICATOR": "KAVA_PROD", "GEO_PICT": "FJ", "FREQ": "A"},
        )

        called_url = mock_client.fetch_data_probe.await_args.args[0]
        assert "/data/DF_KAVA/A.FJ.KAVA_PROD" in called_url

    @pytest.mark.asyncio
    async def test_probe_cache_hit(self, mock_client):
        from tools.probing_tools import _probe_cache, probe_data_url

        # Clear cache before test
        _probe_cache.clear()

        mock_session = AsyncMock()
        mock_session.get = AsyncMock(
            return_value=self._make_availability_response(AVAILABLECONSTRAINT_NONEMPTY)
        )
        mock_client._get_session = AsyncMock(return_value=mock_session)
        mock_client.fetch_data_probe = AsyncMock(return_value=(200, SAMPLE_CSV_NONEMPTY))

        result1 = await probe_data_url(client=mock_client, data_url=SAMPLE_URL)
        result2 = await probe_data_url(client=mock_client, data_url=SAMPLE_URL)

        assert result1["query_fingerprint"] == result2["query_fingerprint"]
        assert result1["status"] == result2["status"]
        # Second call should hit cache — only 1 HTTP call
        assert mock_client.fetch_data_probe.call_count == 1

    @pytest.mark.asyncio
    async def test_probe_cache_separates_shape_parameters(self, mock_client):
        from tools.probing_tools import _probe_cache, probe_data_url

        _probe_cache.clear()
        mock_session = AsyncMock()
        mock_session.get = AsyncMock(
            return_value=self._make_availability_response(AVAILABLECONSTRAINT_NONEMPTY)
        )
        mock_client._get_session = AsyncMock(return_value=mock_session)
        mock_client.fetch_data_probe = AsyncMock(return_value=(200, SAMPLE_CSV_NONEMPTY))

        result1 = await probe_data_url(
            client=mock_client,
            data_url=SAMPLE_URL,
            sample_limit=1,
        )
        result2 = await probe_data_url(
            client=mock_client,
            data_url=SAMPLE_URL,
            sample_limit=5,
        )

        assert len(result1["sample_observations"]) == 1
        assert len(result2["sample_observations"]) == 3
        assert mock_client.fetch_data_probe.call_count == 2

    @pytest.mark.asyncio
    async def test_cached_empty_probe_is_reprobed_after_expiry(self, mock_client, monkeypatch):
        """A query that was empty must not stay "empty" once the provider loads data:
        after the cache TTL the probe asks the provider again."""
        import ttl_cache
        from tools.probing_tools import probe_data_url

        now = [1000.0]
        monkeypatch.setattr(ttl_cache, "_clock", lambda: now[0])
        cache = ttl_cache.TtlCache(max_entries=10, ttl_s=900)

        mock_session = AsyncMock()
        mock_session.get = AsyncMock(
            return_value=self._make_availability_response(AVAILABLECONSTRAINT_EMPTY)
        )
        mock_client._get_session = AsyncMock(return_value=mock_session)
        mock_client.fetch_data_probe = AsyncMock(return_value=(200, SAMPLE_CSV_EMPTY))
        first = await probe_data_url(client=mock_client, data_url=SAMPLE_URL, probe_cache=cache)
        assert first["status"] == "empty"

        # Data arrives upstream. Within the TTL the cached answer stands...
        mock_session.get = AsyncMock(
            return_value=self._make_availability_response(AVAILABLECONSTRAINT_NONEMPTY)
        )
        mock_client.fetch_data_probe = AsyncMock(return_value=(200, SAMPLE_CSV_NONEMPTY))
        now[0] += 899
        assert (await probe_data_url(client=mock_client, data_url=SAMPLE_URL, probe_cache=cache))[
            "status"
        ] == "empty"

        # ...and once it has expired, the provider's new answer comes through.
        now[0] += 2
        later = await probe_data_url(client=mock_client, data_url=SAMPLE_URL, probe_cache=cache)
        assert later["status"] == "nonempty"

    @pytest.mark.parametrize(
        "obs_count,csv_rows,expected_periods",
        [
            # FJ inflation since 2015: one series, six annual observations.
            ("6", ["A,FJ,KAVA_PROD,2015,1"], 6),
            # Two countries, ten years each: the CSV probe sees one row per series.
            ("20", ["A,FJ,KAVA_PROD,2015,1", "A,TO,KAVA_PROD,2015,2"], 10),
        ],
    )
    @pytest.mark.asyncio
    async def test_time_period_count_comes_from_the_exact_count(
        self, mock_client, obs_count, csv_rows, expected_periods
    ):
        """The one-observation-per-series CSV probe must not report 1 period for a
        multi-year series; clients pick line charts from time_period_count."""
        from tools.probing_tools import new_probe_cache, probe_data_url

        mock_session = AsyncMock()
        mock_session.get = AsyncMock(
            return_value=self._make_availability_response(
                AVAILABLECONSTRAINT_NONEMPTY.replace(">794<", ">" + obs_count + "<")
            )
        )
        mock_client._get_session = AsyncMock(return_value=mock_session)
        csv_text = "DATAFLOW,FREQ,GEO_PICT,INDICATOR,TIME_PERIOD,OBS_VALUE\n" + "".join(
            "SPC:DF_KAVA(3.0)," + row + "\n" for row in csv_rows
        )
        mock_client.fetch_data_probe = AsyncMock(return_value=(200, csv_text))

        result = await probe_data_url(
            client=mock_client, data_url=SAMPLE_URL, probe_cache=new_probe_cache()
        )

        assert result["observation_count"] == int(obs_count)
        assert result["time_period_count"] == expected_periods


class TestProbeDataUrlHandler:
    """Test the MCP tool handler for probe_data_url."""

    @pytest.fixture(autouse=True)
    def clear_probe_cache(self):
        from tools.probing_tools import _probe_cache
        _probe_cache.clear()
        yield
        _probe_cache.clear()

    @pytest.mark.asyncio
    async def test_handler_returns_probe_result_model(self):
        from main_server import probe_data_url as handler
        from models.schemas import ProbeResult

        mock_client = MagicMock(spec=SDMXProgressiveClient)
        mock_client.agency_id = "SPC"
        mock_client.endpoint_key = "SPC"
        mock_client.base_url = "https://stats-sdmx-disseminate.pacificdata.org/rest"
        mock_client._get_session = AsyncMock(side_effect=Exception("skip availability"))
        mock_client.fetch_data_probe = AsyncMock(
            return_value=(200, SAMPLE_CSV_NONEMPTY)
        )

        with patch("main_server.get_session_client", return_value=mock_client):
            result = await handler(data_url=SAMPLE_URL)

        assert isinstance(result, ProbeResult)
        assert result.status == "nonempty"
        assert result.observation_count == 3
        assert result.query_fingerprint.startswith("sha256:")

    @pytest.mark.asyncio
    async def test_probe_reports_unit_scale(self):
        from main_server import probe_data_url as handler

        mock_client = MagicMock(spec=SDMXProgressiveClient)
        mock_client.agency_id = "SPC"
        mock_client.endpoint_key = "SPC"
        mock_client.base_url = "https://stats-sdmx-disseminate.pacificdata.org/rest"
        mock_client._get_session = AsyncMock(side_effect=Exception("skip availability"))
        mock_client.fetch_data_probe = AsyncMock(
            return_value=(
                200,
                "DATAFLOW,FREQ,GEO_PICT,INDICATOR,TIME_PERIOD,OBS_VALUE,UNIT_MEASURE,UNIT_MULT\n"
                "SPC:DF_IMTS(4.1),A,TV,AMT,2021,30212,USD,3\n",
            )
        )

        with patch("main_server.get_session_client", return_value=mock_client):
            result = await handler(data_url=SAMPLE_URL)

        assert result.attributes["UNIT_MULT"] == ["3"]
        assert "UNIT_MEASURE" not in result.dimensions
        assert any("UNIT_MULT=3" in note for note in result.notes)

    @pytest.mark.asyncio
    async def test_structured_probe_probes_and_returns_the_build_data_url_url(self):
        """probe_data_url(dataflow_id, filters) must probe, and hand back, exactly the URL
        build_data_url gives, so a client can skip the separate build call."""
        from main_server import build_data_url, probe_data_url

        mock_client = MagicMock(spec=SDMXProgressiveClient)
        mock_client.agency_id = "SPC"
        mock_client.endpoint_key = "SPC"
        mock_client.base_url = "https://example.org/rest"
        mock_client.get_structure_summary = AsyncMock(return_value=_make_mock_structure())
        mock_client._get_session = AsyncMock(side_effect=Exception("skip availability"))
        mock_client.fetch_data_probe = AsyncMock(return_value=(200, SAMPLE_CSV_NONEMPTY))
        filters = {"FREQ": "A", "GEO_PICT": "FJ", "INDICATOR": "KAVA_PROD"}

        with patch("main_server.get_session_client", return_value=mock_client):
            built = await build_data_url(dataflow_id="DF_KAVA", filters=filters, start_period="2020")
            result = await probe_data_url(dataflow_id="DF_KAVA", filters=filters, start_period="2020")

        assert built.url
        assert result.status == "nonempty"
        assert result.data_url == built.url
        probed_url = mock_client.fetch_data_probe.call_args.args[0]
        assert probed_url.split("?")[0] == built.url.split("?")[0]

    @pytest.mark.asyncio
    async def test_a_dataflow_id_as_find_data_writes_it_can_be_probed(self):
        """find_data gives OECD's flows as "AGENCY,ID". The probe answered only
        "Validation failed", and did not say what was wrong with a filter either."""
        from main_server import probe_data_url

        mock_client = MagicMock(spec=SDMXProgressiveClient)
        mock_client.agency_id = "OECD"
        mock_client.endpoint_key = "OECD"
        mock_client.base_url = "https://example.org/rest"
        mock_client.resolve_dataflow_agency = AsyncMock(side_effect=lambda flow, agency, ctx=None: agency)
        mock_client.get_structure_summary = AsyncMock(return_value=_make_mock_structure())
        mock_client._get_session = AsyncMock(side_effect=Exception("skip availability"))
        mock_client.fetch_data_probe = AsyncMock(return_value=(200, SAMPLE_CSV_NONEMPTY))

        with patch("main_server.get_session_client", return_value=mock_client):
            result = await probe_data_url(dataflow_id="OECD.STI,DSD_A@DF_B", filters={"FREQ": "A"})
            wrong = await probe_data_url(dataflow_id="OECD.STI,DSD_A@DF_B", filters={"NOPE": "A"})

        assert result.status == "nonempty"
        assert "/data/OECD.STI,DSD_A@DF_B/A" in result.data_url
        assert mock_client.get_structure_summary.call_args.kwargs["dataflow_id"] == "DSD_A@DF_B"
        assert wrong.status == "error"
        assert "Unknown dimension: NOPE" in wrong.notes[0]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "url, expected",
        [
            ("http://127.0.0.1:8080/internal?x=1", "refused to fetch"),
            ("http://169.254.169.254/latest/meta-data", "refused to fetch"),
            ("https://stats-sdmx-disseminate.pacificdata.org.evil.example/rest/data/X/A", "refused to fetch"),
            ("https://stats-sdmx-disseminate.pacificdata.org@evil.example/rest/data/X/A", "refused to fetch"),
            ("https://data-api.ecb.europa.eu/service/data/EXR/M.USD.EUR.SP00.A", "endpoint='ECB'"),
        ],
    )
    async def test_probe_refuses_urls_outside_the_endpoint_origin(self, url, expected):
        """The public gateway must not fetch arbitrary hosts (SSRF) for any caller,
        code-mode scripts included."""
        from main_server import probe_data_url, suggest_nonempty_queries

        mock_client = MagicMock(spec=SDMXProgressiveClient)
        mock_client.agency_id = "SPC"
        mock_client.endpoint_key = "SPC"
        mock_client.base_url = "https://stats-sdmx-disseminate.pacificdata.org/rest"
        mock_client.fetch_data_probe = AsyncMock(return_value=(200, SAMPLE_CSV_NONEMPTY))
        mock_client._get_session = AsyncMock(side_effect=AssertionError("must not fetch"))

        with patch("main_server.get_session_client", return_value=mock_client):
            probe = await probe_data_url(data_url=url)
            suggest = await suggest_nonempty_queries(data_url=url)

        assert probe.status == "error" and expected in probe.notes[0]
        assert suggest.original_status == "error" and expected in suggest.notes[0]
        mock_client.fetch_data_probe.assert_not_called()

    @pytest.mark.asyncio
    async def test_suggest_reports_unfetchable_structure_as_data_not_a_crash(self):
        import httpx

        from main_server import suggest_nonempty_queries

        mock_client = MagicMock(spec=SDMXProgressiveClient)
        mock_client.agency_id = "SPC"
        mock_client.endpoint_key = "SPC"
        mock_client.base_url = "https://stats-sdmx-disseminate.pacificdata.org/rest"
        mock_client._get_session = AsyncMock(side_effect=Exception("skip availability"))
        mock_client.fetch_data_probe = AsyncMock(return_value=(200, SAMPLE_CSV_EMPTY))
        request = httpx.Request("GET", "https://stats-sdmx-disseminate.pacificdata.org/rest/dataflow/SPC/DF_NOPE")
        mock_client.get_structure_summary = AsyncMock(
            side_effect=httpx.HTTPStatusError("404", request=request, response=httpx.Response(404, request=request))
        )

        with patch("main_server.get_session_client", return_value=mock_client):
            result = await suggest_nonempty_queries(
                data_url="https://stats-sdmx-disseminate.pacificdata.org/rest/data/DF_NOPE/A.FJ?startPeriod=2020"
            )

        assert result.suggestions == []
        assert result.notes[0].startswith("Error: could not fetch the structure of DF_NOPE")


def _make_mock_structure():
    """Build a mock DataStructureSummary for testing."""
    return DataStructureSummary(
        id="DSD_KAVA",
        agency="SPC",
        version="3.0",
        dimensions=[
            DimensionInfo(id="FREQ", position=0, type="Dimension", codelist_ref=None),
            DimensionInfo(id="GEO_PICT", position=1, type="Dimension", codelist_ref=None),
            DimensionInfo(id="INDICATOR", position=2, type="Dimension", codelist_ref=None),
        ],
        key_family=["FREQ", "GEO_PICT", "INDICATOR"],
        attributes=[],
    )


class TestSuggestNonemptyQueries:
    """Test suggest_nonempty_queries implementation."""

    @pytest.fixture(autouse=True)
    def clear_probe_cache(self):
        from tools.probing_tools import _probe_cache
        _probe_cache.clear()
        yield
        _probe_cache.clear()

    @pytest.fixture
    def mock_client(self):
        client = MagicMock(spec=SDMXProgressiveClient)
        client.agency_id = "SPC"
        client.endpoint_key = "SPC"
        client.base_url = "https://stats-sdmx-disseminate.pacificdata.org/rest"
        client.get_structure_summary = AsyncMock(return_value=_make_mock_structure())
        client._get_session = AsyncMock(side_effect=Exception("skip availability"))
        return client

    def _make_availability_response(self, xml_text):
        response = MagicMock()
        response.status_code = 200
        response.content = xml_text.encode("utf-8")
        return response

    @pytest.mark.asyncio
    async def test_original_nonempty_no_suggestions(self, mock_client):
        from tools.probing_tools import suggest_nonempty_queries

        mock_client.fetch_data_probe = AsyncMock(
            return_value=(200, SAMPLE_CSV_NONEMPTY)
        )

        result = await suggest_nonempty_queries(
            client=mock_client, data_url=SAMPLE_URL,
        )

        assert result["original_status"] == "nonempty"
        assert len(result["suggestions"]) == 0
        assert result["probes_used"] == 1

    @pytest.mark.asyncio
    async def test_one_dim_relaxation_finds_data(self, mock_client):
        from tools.probing_tools import suggest_nonempty_queries

        # First call returns empty (original), second returns data (relaxed)
        mock_client.fetch_data_probe = AsyncMock(
            side_effect=[
                (200, SAMPLE_CSV_EMPTY),     # original probe
                (200, SAMPLE_CSV_NONEMPTY),  # first relaxation hits
            ]
        )

        result = await suggest_nonempty_queries(
            client=mock_client, data_url=SAMPLE_URL, max_suggestions=1,
        )

        assert result["original_status"] == "empty"
        assert len(result["suggestions"]) >= 1
        assert result["suggestions"][0]["rank"] == 1
        assert len(result["suggestions"][0]["changed_dimensions"]) == 1
        assert result["probes_used"] >= 2

    @pytest.mark.asyncio
    async def test_budget_exhaustion(self, mock_client):
        from tools.probing_tools import suggest_nonempty_queries

        # All probes return empty
        mock_client.fetch_data_probe = AsyncMock(
            return_value=(200, SAMPLE_CSV_EMPTY)
        )

        result = await suggest_nonempty_queries(
            client=mock_client, data_url=SAMPLE_URL, max_probes=5,
        )

        assert result["original_status"] == "empty"
        assert len(result["suggestions"]) == 0
        assert result["probes_used"] <= 5
        assert any("budget" in n.lower() or "exhausted" in n.lower() for n in result["notes"])

    @pytest.mark.asyncio
    async def test_max_suggestions_limit(self, mock_client):
        from tools.probing_tools import suggest_nonempty_queries

        call_count = 0

        async def side_effect(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return (200, SAMPLE_CSV_EMPTY)  # original
            return (200, SAMPLE_CSV_NONEMPTY)   # relaxation

        mock_client.fetch_data_probe = AsyncMock(side_effect=side_effect)

        result = await suggest_nonempty_queries(
            client=mock_client, data_url=SAMPLE_URL, max_suggestions=2,
        )

        assert len(result["suggestions"]) <= 2

    @pytest.mark.asyncio
    async def test_time_widening_finds_data(self, mock_client):
        from tools.probing_tools import suggest_nonempty_queries

        call_count = 0
        total_dims = 3  # FREQ, GEO_PICT, INDICATOR

        async def side_effect(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            # First call = original, next 3 = dim relaxations, then time widening
            if call_count <= 1 + total_dims:
                return (200, SAMPLE_CSV_EMPTY)
            return (200, SAMPLE_CSV_NONEMPTY)

        mock_client.fetch_data_probe = AsyncMock(side_effect=side_effect)

        result = await suggest_nonempty_queries(
            client=mock_client, data_url=SAMPLE_URL,
        )

        time_suggestions = [
            s for s in result["suggestions"]
            if "TIME_PERIOD" in s["changed_dimensions"]
        ]
        assert len(time_suggestions) >= 1

    @pytest.mark.asyncio
    async def test_a_slow_provider_cannot_hold_the_tool_past_its_time_limit(
        self, mock_client, monkeypatch
    ):
        """Up to 20 probes ran one after another, each allowed 10 s plus 10 s, with no
        overall limit. On a slow provider one call took 181 s and used up the caller's
        whole time limit. What was verified before the limit must still come back."""
        import asyncio
        import time

        from tools import probing_tools

        monkeypatch.setattr(probing_tools, "SUGGEST_TIME_LIMIT_S", 0.3)
        answers = [(200, SAMPLE_CSV_EMPTY), (200, SAMPLE_CSV_NONEMPTY)]

        async def side_effect(*args, **kwargs):
            if answers:
                return answers.pop(0)
            await asyncio.sleep(5)
            return (200, SAMPLE_CSV_NONEMPTY)

        mock_client.fetch_data_probe = AsyncMock(side_effect=side_effect)

        started = time.perf_counter()
        result = await probing_tools.suggest_nonempty_queries(
            client=mock_client, data_url=SAMPLE_URL,
        )

        assert time.perf_counter() - started < 2
        assert result["original_status"] == "empty"
        assert [s["rank"] for s in result["suggestions"]] == [1]
        assert any("time limit" in n for n in result["notes"])
        assert any("GEO_PICT, INDICATOR, TIME_PERIOD" in n for n in result["notes"])
        assert not any("budget" in n for n in result["notes"])

    @pytest.mark.asyncio
    async def test_a_slow_structure_request_counts_towards_the_time_limit(
        self, mock_client, monkeypatch
    ):
        import asyncio
        import time

        from tools import probing_tools

        monkeypatch.setattr(probing_tools, "SUGGEST_TIME_LIMIT_S", 0.3)
        mock_client.fetch_data_probe = AsyncMock(return_value=(200, SAMPLE_CSV_EMPTY))

        async def slow_structure(**kwargs):
            await asyncio.sleep(5)

        mock_client.get_structure_summary = AsyncMock(side_effect=slow_structure)

        started = time.perf_counter()
        result = await probing_tools.suggest_nonempty_queries(
            client=mock_client, data_url=SAMPLE_URL,
        )

        assert time.perf_counter() - started < 2
        assert result["original_status"] == "empty"
        assert result["suggestions"] == []
        assert any("time limit" in n for n in result["notes"])

    @pytest.mark.asyncio
    async def test_an_original_query_that_outlasts_the_limit_is_not_called_empty(
        self, mock_client, monkeypatch
    ):
        import asyncio

        from tools import probing_tools

        monkeypatch.setattr(probing_tools, "SUGGEST_TIME_LIMIT_S", 0.2)

        async def slow_probe(*args, **kwargs):
            await asyncio.sleep(5)

        mock_client.fetch_data_probe = AsyncMock(side_effect=slow_probe)

        result = await probing_tools.suggest_nonempty_queries(
            client=mock_client, data_url=SAMPLE_URL,
        )

        assert result["original_status"] == "error"
        assert result["suggestions"] == []
        assert any("time limit" in n for n in result["notes"])

    @pytest.mark.asyncio
    async def test_an_alternative_the_provider_did_not_answer_for_is_named(self, mock_client):
        """ECB takes 9 to 15 s over a relaxed query and each probe was given 10 s, so
        every alternative failed. The tool answered "empty, no suggestions" with no
        note, although relaxing DATA_PROVIDER had data."""
        from tools.probing_tools import suggest_nonempty_queries

        async def side_effect(url, **kwargs):
            if "/A.FJ.KAVA_PROD?" in url and "startPeriod" in url:
                return (200, SAMPLE_CSV_EMPTY)
            return (0, "timeout")

        mock_client.fetch_data_probe = AsyncMock(side_effect=side_effect)

        result = await suggest_nonempty_queries(client=mock_client, data_url=SAMPLE_URL)

        assert result["original_status"] == "empty"
        assert result["suggestions"] == []
        unread = [n for n in result["notes"] if "did not answer" in n]
        assert len(unread) == 1
        assert "FREQ" in unread[0] and "TIME_PERIOD" in unread[0]

    @pytest.mark.asyncio
    async def test_alternatives_are_probed_a_few_at_a_time_and_ranked_in_order(self, mock_client):
        import asyncio

        from tools.probing_tools import suggest_nonempty_queries

        running = most = calls = 0

        async def side_effect(*args, **kwargs):
            nonlocal running, most, calls
            calls += 1
            if calls == 1:
                return (200, SAMPLE_CSV_EMPTY)
            running += 1
            most = max(most, running)
            await asyncio.sleep(0.05 / calls)  # later ones answer first
            running -= 1
            return (200, SAMPLE_CSV_NONEMPTY)

        mock_client.fetch_data_probe = AsyncMock(side_effect=side_effect)

        result = await suggest_nonempty_queries(client=mock_client, data_url=SAMPLE_URL)

        assert 1 < most <= 4
        assert [s["rank"] for s in result["suggestions"]] == [1, 2, 3, 4]
        assert [s["changed_dimensions"] for s in result["suggestions"]] == [
            ["FREQ"], ["GEO_PICT"], ["INDICATOR"], ["TIME_PERIOD"],
        ]

    @pytest.mark.asyncio
    async def test_calls_side_by_side_share_the_probes_a_provider_gets(self, mock_client):
        """A model asks for alternatives to three empty queries at once. Four probes for
        each made twelve, and SPC's public server went from 12 to 38 s per answer."""
        import asyncio

        from tools.probing_tools import suggest_nonempty_queries

        running = most = 0

        async def side_effect(url, **kwargs):
            nonlocal running, most
            running += 1
            most = max(most, running)
            await asyncio.sleep(0.01)
            running -= 1
            return (200, SAMPLE_CSV_EMPTY)

        mock_client.fetch_data_probe = AsyncMock(side_effect=side_effect)

        results = await asyncio.gather(
            *(suggest_nonempty_queries(client=mock_client, data_url=SAMPLE_URL) for _ in range(3))
        )

        assert most <= 4
        assert [r["probes_used"] for r in results] == [5, 5, 5]

    @pytest.mark.asyncio
    async def test_suggestions_use_availability_without_csv_for_empty_candidate(self, mock_client):
        from tools.probing_tools import suggest_nonempty_queries

        mock_session = AsyncMock()
        mock_session.get = AsyncMock(
            side_effect=[
                self._make_availability_response(AVAILABLECONSTRAINT_EMPTY),
                self._make_availability_response(AVAILABLECONSTRAINT_EMPTY),
                self._make_availability_response(AVAILABLECONSTRAINT_EMPTY),
                self._make_availability_response(AVAILABLECONSTRAINT_EMPTY),
                self._make_availability_response(AVAILABLECONSTRAINT_EMPTY),
            ]
        )
        mock_client._get_session = AsyncMock(return_value=mock_session)
        mock_client.fetch_data_probe = AsyncMock()

        result = await suggest_nonempty_queries(
            client=mock_client,
            data_url=SAMPLE_URL,
            max_probes=5,
        )

        assert result["original_status"] == "empty"
        assert result["suggestions"] == []
        assert mock_client.fetch_data_probe.call_count == 0

    @pytest.mark.asyncio
    async def test_suggestions_fill_series_and_time_counts_from_availability(self, mock_client):
        from tools.probing_tools import suggest_nonempty_queries

        mock_session = AsyncMock()
        mock_session.get = AsyncMock(
            side_effect=[
                self._make_availability_response(AVAILABLECONSTRAINT_EMPTY),
                self._make_availability_response(AVAILABLECONSTRAINT_EMPTY),
                self._make_availability_response(AVAILABLECONSTRAINT_EMPTY),
                self._make_availability_response(AVAILABLECONSTRAINT_EMPTY),
                self._make_availability_response(AVAILABLECONSTRAINT_NONEMPTY),
            ]
        )
        mock_client._get_session = AsyncMock(return_value=mock_session)
        mock_client.fetch_data_probe = AsyncMock()

        result = await suggest_nonempty_queries(
            client=mock_client,
            data_url=SAMPLE_URL,
            max_suggestions=1,
        )

        assert len(result["suggestions"]) == 1
        suggestion = result["suggestions"][0]
        assert suggestion["probe_result"]["observation_count"] == 794
        assert suggestion["probe_result"]["series_count"] == 1
        assert suggestion["probe_result"]["time_period_count"] == 794
        assert mock_client.fetch_data_probe.call_count == 0

    @pytest.mark.asyncio
    async def test_suggestions_preserve_non_time_query_params(self, mock_client):
        from tools.probing_tools import suggest_nonempty_queries

        mock_client.fetch_data_probe = AsyncMock(
            side_effect=[
                (200, SAMPLE_CSV_EMPTY),
                (200, SAMPLE_CSV_NONEMPTY),
            ]
        )
        url_with_params = (
            "https://stats-sdmx-disseminate.pacificdata.org/rest"
            "/data/DF_KAVA/A.FJ.KAVA_PROD"
            "?dimensionAtObservation=AllDimensions&format=jsondata&startPeriod=2020"
        )

        result = await suggest_nonempty_queries(
            client=mock_client,
            data_url=url_with_params,
            max_suggestions=1,
        )

        assert len(result["suggestions"]) == 1
        suggested_url = result["suggestions"][0]["suggested_data_url"]
        assert "dimensionAtObservation=AllDimensions" in suggested_url
        assert "format=jsondata" in suggested_url

    @pytest.mark.asyncio
    async def test_suggestions_use_versioned_flow_ref_for_structure_lookup(self, mock_client):
        from tools.probing_tools import suggest_nonempty_queries

        mock_client.fetch_data_probe = AsyncMock(
            side_effect=[
                (200, SAMPLE_CSV_EMPTY),
                (200, SAMPLE_CSV_NONEMPTY),
            ]
        )
        versioned_url = (
            "https://stats-sdmx-disseminate.pacificdata.org/rest"
            "/data/SPC,DF_KAVA,3.0/A.FJ.KAVA_PROD?startPeriod=2020&endPeriod=2024"
        )

        await suggest_nonempty_queries(
            client=mock_client,
            data_url=versioned_url,
            max_suggestions=1,
        )

        mock_client.get_structure_summary.assert_awaited_once_with(
            dataflow_id="DF_KAVA",
            agency_id="SPC",
            version="3.0",
        )


class TestSuggestNonemptyHandler:
    """Test the MCP tool handler for suggest_nonempty_queries."""

    @pytest.fixture(autouse=True)
    def clear_probe_cache(self):
        from tools.probing_tools import _probe_cache
        _probe_cache.clear()
        yield
        _probe_cache.clear()

    @pytest.mark.asyncio
    async def test_handler_returns_suggestion_result_model(self):
        from main_server import suggest_nonempty_queries as handler
        from models.schemas import SuggestionResult

        mock_client = MagicMock(spec=SDMXProgressiveClient)
        mock_client.agency_id = "SPC"
        mock_client.endpoint_key = "SPC"
        mock_client.base_url = "https://stats-sdmx-disseminate.pacificdata.org/rest"
        mock_client._get_session = AsyncMock(side_effect=Exception("skip availability"))
        mock_client.fetch_data_probe = AsyncMock(
            return_value=(200, SAMPLE_CSV_NONEMPTY)
        )
        mock_client.get_structure_summary = AsyncMock(
            return_value=_make_mock_structure()
        )

        with patch("main_server.get_session_client", return_value=mock_client):
            result = await handler(data_url=SAMPLE_URL)

        assert isinstance(result, SuggestionResult)
        assert result.original_status == "nonempty"


class TestFetchDataProbe406Retry:
    """SDMXProgressiveClient.fetch_data_probe retries a 406 as text/csv.

    ECB answers 406 to the standard SDMx-CSV Accept type but 200 to plain
    text/csv (verified live 2026-07-27). The retry keys on the observed
    406 + SDMx-CSV Accept combination, not on provider name, so any
    provider with the same divergence is handled automatically.
    """

    @pytest.mark.asyncio
    async def test_probe_retries_with_plain_csv_on_406(self):
        calls = []

        class FakeSession:
            async def get(self, url, headers=None, timeout=None):
                calls.append(headers["Accept"])

                class R:
                    status_code = 406 if "vnd.sdmx" in headers["Accept"] else 200
                    text = "" if status_code == 406 else "K,TIME_PERIOD,OBS_VALUE\nx,2020,1\n"

                return R()

        client = SDMXProgressiveClient(base_url="https://x/service", agency_id="ECB")
        client.session = FakeSession()

        status, text = await client.fetch_data_probe("https://x/service/data/EXR/D.USD")

        assert status == 200
        assert "OBS_VALUE" in text
        assert len(calls) == 2
        assert "vnd.sdmx" in calls[0]
        assert calls[1] == "text/csv"

    @pytest.mark.asyncio
    async def test_probe_does_not_retry_when_the_first_attempt_succeeds(self):
        calls = []

        class FakeSession:
            async def get(self, url, headers=None, timeout=None):
                calls.append(headers["Accept"])

                class R:
                    status_code = 200
                    text = "K,TIME_PERIOD,OBS_VALUE\nx,2020,1\n"

                return R()

        client = SDMXProgressiveClient(base_url="https://x/service", agency_id="SPC")
        client.session = FakeSession()

        status, _text = await client.fetch_data_probe("https://x/service/data/DF/all")

        assert status == 200
        assert len(calls) == 1

    @pytest.mark.asyncio
    async def test_probe_does_not_retry_a_406_for_a_non_csv_accept(self):
        """A 406 against XML/JSON Accept types is not retried: the retry is
        scoped to the SDMx-CSV divergence, not to 406 in general."""
        calls = []

        class FakeSession:
            async def get(self, url, headers=None, timeout=None):
                calls.append(headers["Accept"])

                class R:
                    status_code = 406
                    text = ""

                return R()

        client = SDMXProgressiveClient(base_url="https://x/service", agency_id="ECB")
        client.session = FakeSession()

        status, text = await client.fetch_data_probe(
            "https://x/service/data/EXR/D.USD",
            accept="application/vnd.sdmx.genericdata+xml;version=2.1",
        )

        assert status == 406
        assert text == ""
        assert len(calls) == 1
