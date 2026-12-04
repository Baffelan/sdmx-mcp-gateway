"""TtlCache: entries expire and the size bound holds."""

import pytest

import ttl_cache
from ttl_cache import TtlCache


def test_entry_expires_at_ttl(monkeypatch):
    now = [100.0]
    monkeypatch.setattr(ttl_cache, "_clock", lambda: now[0])
    cache: TtlCache[str, str] = TtlCache(max_entries=4, ttl_s=60)
    cache.put("DF_CPI", "3.2")

    now[0] += 59.9
    age_s, value = cache.get_with_age("DF_CPI")
    assert (age_s, value) == (pytest.approx(59.9), "3.2")

    now[0] += 0.1
    assert cache.get("DF_CPI") is None
    assert len(cache) == 0  # an expired entry is dropped when looked up


def test_put_refreshes_the_timestamp(monkeypatch):
    now = [0.0]
    monkeypatch.setattr(ttl_cache, "_clock", lambda: now[0])
    cache: TtlCache[str, int] = TtlCache(max_entries=4, ttl_s=10)
    cache.put("k", 1)
    now[0] = 8
    cache.put("k", 2)
    now[0] = 15
    assert cache.get("k") == 2


def test_bound_evicts_the_oldest_entry():
    cache: TtlCache[str, int] = TtlCache(max_entries=2, ttl_s=60)
    cache.put("a", 1)
    cache.put("b", 2)
    cache.put("a", 3)  # re-put makes "a" the newest
    cache.put("c", 4)
    assert "b" not in cache
    assert cache.get("a") == 3
    assert cache.get("c") == 4
    assert len(cache) == 2
