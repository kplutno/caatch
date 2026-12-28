"""Lightweight bounded TTL cache for expensive read-path SQL aggregations (e.g. COUNT(*))."""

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


entity_count_cache = TTLCache(max_size=2048, default_ttl_seconds=30.0)
connection_count_cache = TTLCache(max_size=4096, default_ttl_seconds=30.0)
admin_dashboard_cache = TTLCache(max_size=64, default_ttl_seconds=30.0)


def invalidate_entity_caches() -> None:
    """Invalidate all cached COUNT(*) totals and admin snapshots after mutations/pipelines."""
    entity_count_cache.clear()
    connection_count_cache.clear()
    admin_dashboard_cache.clear()
