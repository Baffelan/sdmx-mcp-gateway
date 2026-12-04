"""Tests for the process-wide GatewayState (client pool, registry, close)."""

from __future__ import annotations

import asyncio
from unittest.mock import patch

import pytest

from app_context import AppContext, GatewayState, app_lifespan


@pytest.mark.asyncio
async def test_pool_reuse_returns_same_client():
    """Second call for the same endpoint returns the existing client."""
    state = GatewayState(default_endpoint_key="SPC")
    c1 = await state.get_or_create_client("SPC")
    c2 = await state.get_or_create_client("SPC")
    assert c1 is c2


@pytest.mark.asyncio
async def test_pool_isolation_distinct_endpoints():
    """Different endpoints yield distinct client instances."""
    state = GatewayState(default_endpoint_key="SPC")
    c_spc = await state.get_or_create_client("SPC")
    c_ecb = await state.get_or_create_client("ECB")
    assert c_spc is not c_ecb
    assert c_spc.endpoint_key == "SPC"
    assert c_ecb.endpoint_key == "ECB"


@pytest.mark.asyncio
async def test_pool_concurrent_creation_shares_client():
    """Two gather'd creations for the same endpoint share one client."""
    state = GatewayState(default_endpoint_key="SPC")

    from sdmx_progressive_client import SDMXProgressiveClient

    call_count = 0
    real_init = SDMXProgressiveClient.__init__

    def counting_init(self, *args, **kwargs):
        nonlocal call_count
        call_count += 1
        real_init(self, *args, **kwargs)

    with patch.object(SDMXProgressiveClient, "__init__", counting_init):
        results = await asyncio.gather(
            state.get_or_create_client("SPC"),
            state.get_or_create_client("SPC"),
            state.get_or_create_client("SPC"),
        )

    assert results[0] is results[1] is results[2]
    assert call_count == 1


@pytest.mark.asyncio
async def test_pool_unknown_endpoint_raises():
    """get_or_create_client on an unknown key raises KeyError (from SDMX_ENDPOINTS lookup)."""
    state = GatewayState(default_endpoint_key="SPC")
    with pytest.raises(KeyError):
        await state.get_or_create_client("BOGUS")


@pytest.mark.asyncio
async def test_pool_pending_cleanup_on_failure():
    """If _build raises, pending[key] is cleared and a fresh call can succeed."""
    state = GatewayState(default_endpoint_key="SPC")

    from sdmx_progressive_client import SDMXProgressiveClient

    fail_first = [True]
    real_init = SDMXProgressiveClient.__init__

    def flaky_init(self, *args, **kwargs):
        if fail_first[0]:
            fail_first[0] = False
            raise RuntimeError("simulated build failure")
        real_init(self, *args, **kwargs)

    with patch.object(SDMXProgressiveClient, "__init__", flaky_init):
        with pytest.raises(RuntimeError):
            await state.get_or_create_client("SPC")
        # pending must be cleared
        assert "SPC" not in state.pending
        # Fresh call succeeds now that init no longer raises
        client = await state.get_or_create_client("SPC")
        assert client.endpoint_key == "SPC"


@pytest.mark.asyncio
async def test_close_partial_failure_does_not_raise():
    """If one client close() raises, others still get closed and no exception propagates."""
    import types

    state = GatewayState(default_endpoint_key="SPC")

    c_spc = await state.get_or_create_client("SPC")
    c_ecb = await state.get_or_create_client("ECB")

    # Fake open sessions so close() is attempted on both
    c_spc.session = object()  # type: ignore[assignment]
    c_ecb.session = object()  # type: ignore[assignment]

    closed: list[str] = []

    async def good_close(self):
        closed.append(self.endpoint_key)

    async def bad_close(self):
        closed.append(self.endpoint_key)
        raise RuntimeError("boom")

    # Patch each instance's close directly
    c_spc.close = types.MethodType(bad_close, c_spc)  # type: ignore[assignment]
    c_ecb.close = types.MethodType(good_close, c_ecb)  # type: ignore[assignment]
    await state.close()

    assert set(closed) == {"SPC", "ECB"}
    assert state.clients == {}


def test_register_dataflow_concurrent_with_snapshot_is_atomic():
    """Audit M3: register_dataflow's setdefault+add is two operations
    with a yield window between them. Concurrent writers for a previously-
    unseen endpoint key could each create a fresh set and one's addition
    gets lost. Concurrent readers iterating known_dataflows.items() could
    also raise "dictionary changed size during iteration".

    The lock + snapshot_known_dataflows helper close both windows.
    This stress test races 4 writers on distinct (previously-missing)
    endpoint keys against 4 snapshot readers and asserts:
      a. every written dataflow id ends up in the registry
      b. readers never raise
    """
    import threading

    state = GatewayState(default_endpoint_key="SPC")

    n_writers = 4
    n_readers = 4
    per_writer = 200
    stop = threading.Event()
    reader_errors: list[BaseException] = []
    reader_errors_lock = threading.Lock()

    def writer(prefix: str) -> None:
        # Each writer uses its own endpoint key so the setdefault race
        # on missing-key is triggered repeatedly across writers.
        for i in range(per_writer):
            state.register_dataflow("EP_" + prefix, "DF_" + prefix + "_" + str(i))

    def reader() -> None:
        while not stop.is_set():
            try:
                snap = state.snapshot_known_dataflows()
                # Consume to expose any laziness
                sum(len(v) for v in snap.values())
            except BaseException as e:
                with reader_errors_lock:
                    reader_errors.append(e)
                return

    writers = [
        threading.Thread(target=writer, args=(chr(ord("A") + i),))
        for i in range(n_writers)
    ]
    readers = [threading.Thread(target=reader) for _ in range(n_readers)]

    for t in readers:
        t.start()
    for t in writers:
        t.start()
    for t in writers:
        t.join()
    stop.set()
    for t in readers:
        t.join(timeout=2.0)

    assert not reader_errors, (
        "Expected zero reader exceptions; got " + str(len(reader_errors))
        + ": " + repr([type(e).__name__ + ": " + str(e) for e in reader_errors[:3]])
    )
    # Every written entry must be present. No race-swallowed additions.
    for i in range(n_writers):
        prefix = chr(ord("A") + i)
        got = state.known_dataflows["EP_" + prefix]
        expected = {"DF_" + prefix + "_" + str(j) for j in range(per_writer)}
        assert got == expected, (
            "EP_" + prefix + ": expected " + str(len(expected))
            + " entries, got " + str(len(got))
        )




@pytest.mark.asyncio
async def test_lifespan_uses_sdmx_endpoint_env_and_closes_pool(monkeypatch):
    """app_lifespan seeds the process default from SDMX_ENDPOINT and empties
    the client pool on exit."""
    monkeypatch.setenv("SDMX_ENDPOINT", "ECB")
    async with app_lifespan(None) as app_ctx:  # type: ignore[arg-type]
        assert isinstance(app_ctx, AppContext)
        assert app_ctx.state.default_endpoint_key == "ECB"
        assert app_ctx.get_endpoint_info()["key"] == "ECB"
        client = await app_ctx.get_client()
        assert client.endpoint_key == "ECB"
        state = app_ctx.state
    assert state.clients == {}


@pytest.mark.asyncio
async def test_lifespan_rejects_unknown_default_endpoint(monkeypatch):
    """A bad SDMX_ENDPOINT fails at startup rather than on first tool call."""
    monkeypatch.setenv("SDMX_ENDPOINT", "BOGUS")
    with pytest.raises(ValueError, match="BOGUS"):
        async with app_lifespan(None):  # type: ignore[arg-type]
            pass
