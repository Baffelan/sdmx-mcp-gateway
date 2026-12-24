"""OECD answers "NoRecordsFound" when lastNObservations meets an endPeriod.

It takes the last observation of the whole series and then applies the
period, so a series that goes on later vanishes. The probe reported "empty"
with observation_count 103, and models kept rewriting a correct query.
"""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from tools.probing_tools import probe_data_url

BASE = "https://sdmx.example.org/rest"
CSV = "DATAFLOW,GEO,TIME_PERIOD,OBS_VALUE\nF,US,2026-11,4.0\n"


def _client(answer):
    client = MagicMock()
    client.endpoint_key = "OECD"
    client.agency_id = "OECD"
    client.base_url = BASE
    client.fetch_data_probe = AsyncMock(side_effect=answer)
    return client


def _availability(value):
    return patch(
        "tools.probing_tools._preflight_with_availableconstraint", AsyncMock(return_value=value)
    )


NONEMPTY = {"status": "nonempty", "observation_count": 11, "series_count": 1}


@pytest.mark.parametrize(
    ("query", "requests"),
    [("startPeriod=2026-01", 1), ("startPeriod=2026-01&endPeriod=2026-11", 2)],
)
async def test_a_bounded_query_with_data_is_not_reported_empty(query, requests):
    def oecd(url, timeout):
        limited = "lastNObservations" in url and "endPeriod" in url
        return (404, "NoRecordsFound") if limited else (200, CSV)

    client = _client(oecd)
    with _availability(NONEMPTY):
        result = await probe_data_url(client, data_url=BASE + "/data/A,F/US?" + query)
    assert result["status"] == "nonempty"
    assert result["observation_count"] == 11
    assert client.fetch_data_probe.await_count == requests


async def test_no_retry_when_availability_confirms_the_query_is_empty():
    client = _client(lambda url, timeout: (404, "NoRecordsFound"))
    empty = {"status": "empty", "observation_count": 0, "notes": ["zero"]}
    with _availability(empty):
        result = await probe_data_url(client, data_url=BASE + "/data/A,F/XX?startPeriod=2026-01")
    assert result["status"] == "empty"
    assert client.fetch_data_probe.await_count == 1


async def test_an_empty_result_never_claims_observations():
    client = _client(lambda url, timeout: (404, "NoRecordsFound"))
    with _availability(NONEMPTY):
        result = await probe_data_url(client, data_url=BASE + "/data/A,F/YY")
    assert result["status"] == "empty"
    assert result["observation_count"] == 0
    assert any("11" in n for n in result["notes"])


async def test_provider_error_text_reaches_the_caller():
    client = _client(lambda url, timeout: (403, "Not enough key values, expecting 9 got 8"))
    with _availability(None):
        result = await probe_data_url(client, data_url=BASE + "/data/A,F/ZZ")
    assert any("expecting 9 got 8" in n for n in result["notes"])


async def test_the_sample_is_the_latest_and_its_count_is_not_passed_off_as_the_total():
    """ECB gives no counts. A probe from 2026-06 sampled June, said one period, and a
    model reported June as the latest month; the series ran to November."""
    client = _client(lambda url, timeout: (200, CSV))
    with _availability(None):
        result = await probe_data_url(client, data_url=BASE + "/data/E,X/US?startPeriod=2026-06")
        exact = await probe_data_url(client, data_url=BASE + "/data/E,X/US?lastNObservations=1")
    assert "lastNObservations=1" in client.fetch_data_probe.await_args_list[0].args[0]
    assert any("not the whole query" in n for n in result["notes"])
    assert exact["notes"] == []
