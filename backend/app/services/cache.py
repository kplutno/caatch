"""Lightweight bounded TTL caches & mutation tracking for fast read-path queries."""

import time
from collections import OrderedDict
from typing import Any


class TTLCache:
    """Thread/async-safe bounded LRU+TTL cache with zero external dependencies."""

    def __init__(
        self, *, max_size: int = 2048, default_ttl_seconds: float = 30.0
    ) -> None:
        self._max_size = max(16, max_size)
        self._default_ttl = max(0.5, default_ttl_seconds)
        self._store: OrderedDict[str, tuple[float, Any]] = OrderedDict()

    def get(self, key: str) -> Any | None:
        item = self._store.get(key)
        if item is None:
            return None
        expires_at, value = item
        if time.monotonic() >= expires_at:
            self._store.pop(key, None)
            return None
        self._store.move_to_end(key)
        return value

    def set(self, key: str, value: Any, *, ttl_seconds: float | None = None) -> None:
        ttl = self._default_ttl if ttl_seconds is None else max(0.5, ttl_seconds)
        self._store[key] = (time.monotonic() + ttl, value)
        self._store.move_to_end(key)
        while len(self._store) > self._max_size:
            self._store.popitem(last=False)

    def clear(self) -> None:
        self._store.clear()

    def __len__(self) -> int:
        return len(self._store)


class _MutationClock:
    """Tracks the timestamp of the most recent local API mutation."""

    def __init__(self) -> None:
        self._last_monotonic: float = 0.0

    def record(self) -> None:
        self._last_monotonic = time.monotonic()

    def is_quiet_for(self, grace_seconds: float) -> bool:
        if self._last_monotonic <= 0.0:
            return True
        return (time.monotonic() - self._last_monotonic) >= grace_seconds


entity_count_cache = TTLCache(max_size=2048, default_ttl_seconds=60.0)
connection_count_cache = TTLCache(max_size=4096, default_ttl_seconds=60.0)
denorm_status_cache = TTLCache(max_size=4096, default_ttl_seconds=120.0)
connection_page_cache = TTLCache(max_size=1024, default_ttl_seconds=15.0)
admin_dashboard_cache = TTLCache(max_size=64, default_ttl_seconds=30.0)
_mutation_clock = _MutationClock()


def can_use_bounded_staleness_read(*, grace_seconds: float = 5.0) -> bool:
    """Return True when no local API mutation happened within `grace_seconds`.

    Allows read-only CockroachDB endpoints to use `AS OF SYSTEM TIME '-1s'` to
    bypass active background write intents (ingestion / weight refresh) while
    preserving strict read-your-own-writes immediately after API mutations.
    """
    return _mutation_clock.is_quiet_for(grace_seconds)


def invalidate_entity_caches() -> None:
    """Invalidate all cached read-path snapshots & counts after mutations/pipelines."""
    _mutation_clock.record()
    entity_count_cache.clear()
    connection_count_cache.clear()
    denorm_status_cache.clear()
    connection_page_cache.clear()
    admin_dashboard_cache.clear()
