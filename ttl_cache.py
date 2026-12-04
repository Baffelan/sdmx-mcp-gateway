"""Bounded cache whose entries expire.

Every gateway cache of provider answers uses this: dataflow listings,
structure summaries, resolved "latest" versions and probe results. None of
them may outlive SDMX_CACHE_TTL_S (default 900 s, 15 minutes).

The gateway never caches the data itself (dashboards fetch their data URLs
live from the provider), but stale metadata can still steer a model wrong
without any visible error: a code relabelled upstream keeps its old name, a
new DSD version is ignored, a query that has since received data still reads
as "empty". Expiry bounds how long such a mismatch can last, so it is not
optional; the caches live as long as the process, which in production is
until the next deploy.
"""

from __future__ import annotations

import os
import time
from collections import OrderedDict
from collections.abc import Hashable
from typing import Generic, TypeVar

CACHE_TTL_S = float(os.getenv("SDMX_CACHE_TTL_S", "900"))

# Indirection so tests can move time for the caches without touching the
# event loop's clock (asyncio also reads time.monotonic).
_clock = time.monotonic

K = TypeVar("K", bound=Hashable)
V = TypeVar("V")


class TtlCache(Generic[K, V]):
    """Insertion-ordered cache: entries expire after `ttl_s`, oldest evicted past `max_entries`."""

    def __init__(self, max_entries: int, ttl_s: float = CACHE_TTL_S) -> None:
        self.max_entries = max_entries
        self.ttl_s = ttl_s
        self._entries: OrderedDict[K, tuple[float, V]] = OrderedDict()

    def get_with_age(self, key: K) -> tuple[float, V] | None:
        """Return (age in seconds, value) for a live entry; drop and miss an expired one."""
        entry = self._entries.get(key)
        if entry is None:
            return None
        stored_at, value = entry
        age_s = _clock() - stored_at
        if age_s >= self.ttl_s:
            del self._entries[key]
            return None
        return age_s, value

    def get(self, key: K) -> V | None:
        hit = self.get_with_age(key)
        return None if hit is None else hit[1]

    def put(self, key: K, value: V) -> None:
        self._entries[key] = (_clock(), value)
        self._entries.move_to_end(key)
        while len(self._entries) > self.max_entries:
            self._entries.popitem(last=False)

    def __contains__(self, key: object) -> bool:
        return self.get_with_age(key) is not None  # type: ignore[arg-type]

    def __len__(self) -> int:
        """Stored entries, including expired ones not yet looked up."""
        return len(self._entries)

    def clear(self) -> None:
        self._entries.clear()
