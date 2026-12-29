"""Exponential backoff with jitter for resilient network, sink, and DB operations."""

import asyncio
import random
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TypeVar

T = TypeVar("T")


@dataclass(frozen=True)
class RetryPolicy:
    """Bounded exponential backoff with randomized jitter."""

    max_attempts: int = 5
    base_delay_seconds: float = 1.0
    max_delay_seconds: float = 60.0
    multiplier: float = 2.0
    jitter_ratio: float = 0.25

    def delay_for_attempt(self, attempt: int) -> float:
        """Compute backoff delay for 1-based failed attempt number."""
        raw = min(
            self.max_delay_seconds,
            self.base_delay_seconds * (self.multiplier ** max(0, attempt - 1)),
        )
        if self.jitter_ratio <= 0 or raw <= 0:
            return raw
        spread = raw * self.jitter_ratio
        return max(0.0, raw + random.uniform(-spread, spread))


async def retry_async(
    operation: Callable[[], Awaitable[T]],
    *,
    policy: RetryPolicy | None = None,
    retry_on: tuple[type[BaseException], ...] = (Exception,),
    on_retry: Callable[[int, BaseException, float], None] | None = None,
) -> T:
    """Execute an async operation with exponential backoff and jitter."""
    cfg = policy or RetryPolicy()
    attempts = max(1, cfg.max_attempts)
    last_exc: BaseException | None = None

    for attempt in range(1, attempts + 1):
        try:
            return await operation()
        except retry_on as exc:
            last_exc = exc
            if attempt >= attempts:
                raise
            delay = cfg.delay_for_attempt(attempt)
            if on_retry is not None:
                on_retry(attempt, exc, delay)
            if delay > 0:
                await asyncio.sleep(delay)

    assert last_exc is not None
    raise last_exc
