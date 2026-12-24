"""How long a probe waits, and how often it asks.

Models met `probe_data_url`'s 10 s limit on a slow SPC day, read "provider
unreachable", and spent another step repeating the call with a longer limit.
"""

import asyncio
import time
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
import respx

from sdmx_progressive_client import SDMXProgressiveClient
from tools import probing_tools
from tools.probing_tools import probe_data_url

BASE = "https://sdmx.example.org/rest"
URL = BASE + "/data/A,F,1.0/US"
CSV = "DATAFLOW,GEO,TIME_PERIOD,OBS_VALUE\nF,US,2026-11,4.0\n"
COUNTS = {"status": "nonempty", "observation_count": 11, "series_count": 1}
NONE_THERE = {"status": "empty", "observation_count": 0, "notes": ["zero"]}


@pytest.fixture(autouse=True)
def clear_probe_cache():
    probing_tools._probe_cache.clear()
    yield
    probing_tools._probe_cache.clear()


async def _probe(answer, availability, **options):
    """Probe with a data answer and an availability answer, each a (delay, value) pair."""

    async def data(url, timeout):
        await asyncio.sleep(answer[0])
        return answer[1]

    async def preflight(**_):
        await asyncio.sleep(availability[0])
        return availability[1]

    client = MagicMock(endpoint_key="SPC", agency_id="SPC", base_url=BASE)
    client.fetch_data_probe = data
    with patch("tools.probing_tools._preflight_with_availableconstraint", preflight):
        return await asyncio.wait_for(probe_data_url(client, data_url=URL, **options), 5)


def test_the_longest_default_probe_ends_before_surfer_gives_up_on_the_stream():
    assert 2 * probing_tools.DEFAULT_PROBE_TIMEOUT_MS < 120_000


async def test_a_slow_availability_does_not_hold_back_data_that_has_arrived(monkeypatch):
    monkeypatch.setattr(probing_tools, "AVAILABILITY_WAIT_S", 0.05)
    started = time.perf_counter()
    result = await _probe((0, (200, CSV)), (3, COUNTS))
    assert time.perf_counter() - started < 1
    assert result["status"] == "nonempty"
    assert any("gives no counts" in n for n in result["notes"])


async def test_counts_that_arrive_in_time_are_used():
    result = await _probe((0, (200, CSV)), (0.05, COUNTS))
    assert result["observation_count"] == 11


async def test_without_data_the_availability_is_awaited_in_full(monkeypatch):
    """It is what tells an empty query from a data service that failed."""
    monkeypatch.setattr(probing_tools, "AVAILABILITY_WAIT_S", 0.01)
    result = await _probe((0, (500, "")), (0.1, NONE_THERE))
    assert result["status"] == "empty"


async def test_an_availability_that_never_answers_cannot_hold_a_failed_probe():
    """The HTTP client's limit is per read, so a trickling answer would pass it."""

    async def never(*_, **__):
        await asyncio.sleep(60)

    client = MagicMock(endpoint_key="SPC", agency_id="SPC", base_url=BASE)
    client.fetch_data_probe = never
    client._get_session = AsyncMock(return_value=MagicMock(get=never))
    result = await asyncio.wait_for(probe_data_url(client, data_url=URL, timeout_ms=50), 2)
    assert "did not answer within" in result["notes"][0]


async def test_a_dropped_availability_request_is_closed_before_the_probe_returns(monkeypatch):
    monkeypatch.setattr(probing_tools, "AVAILABILITY_WAIT_S", 0.01)
    closed = []

    async def preflight(**_):
        try:
            await asyncio.sleep(60)
        finally:
            await asyncio.sleep(0)  # closing a connection yields to the loop
            closed.append(True)

    client = MagicMock(endpoint_key="SPC", agency_id="SPC", base_url=BASE)
    client.fetch_data_probe = AsyncMock(return_value=(200, CSV))
    with patch("tools.probing_tools._preflight_with_availableconstraint", preflight):
        await probe_data_url(client, data_url=URL)
    assert closed == [True]


async def test_a_timeout_says_so_instead_of_calling_the_provider_unreachable():
    result = await _probe((2, (200, CSV)), (0, None), timeout_ms=50)
    assert result["status"] == "error"
    assert "did not answer within 0.05 s" in result["notes"][0]


@respx.mock
async def test_the_client_tells_a_timeout_from_an_unreachable_provider():
    respx.get(URL).mock(side_effect=[httpx.ReadTimeout("slow"), httpx.ConnectError("down")])
    client = SDMXProgressiveClient(base_url=BASE, agency_id="A")
    assert await client.fetch_data_probe(URL) == (0, "timeout")
    assert await client.fetch_data_probe(URL) == (0, "")


@respx.mock
@pytest.mark.parametrize("method", ["fetch_data_probe", "fetch_observations_csv"])
async def test_ecb_is_asked_once_in_the_format_it_serves(method):
    route = respx.get(URL).respond(200, text=CSV)
    client = SDMXProgressiveClient(base_url=BASE, agency_id="ECB", endpoint_key="ECB")
    assert await getattr(client, method)(URL) == (200, CSV)
    assert [call.request.headers["accept"] for call in route.calls] == ["text/csv"]
