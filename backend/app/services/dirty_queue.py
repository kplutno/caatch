"""Lightweight durable dirty-work queue helper decoupling sync API writes from ingestion compute."""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from datetime import UTC, datetime

from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.projections import DirtyWorkQueue


async def enqueue_dirty_work(
    session: AsyncSession,
    *,
    reason: str,
    entity_ids: Sequence[uuid.UUID] = (),
    entity_type: str | None = None,
    commit: bool = True,
) -> int:
    """Append lightweight dirty-work records for offline ingestion/precompute workers.

    Takes <1ms and replaces all synchronous inline clustering, media-rating scans,
    and score recomputations on interactive HTTP write paths.
    """
    now = datetime.now(UTC).replace(tzinfo=None)
    count = 0
    if entity_ids:
        seen: set[uuid.UUID] = set()
        for eid in entity_ids:
            if eid in seen:
                continue
            seen.add(eid)
            session.add(
                DirtyWorkQueue(
                    entity_id=eid,
                    entity_type=entity_type,
                    reason=reason,
                    created_at=now,
                    processed_at=None,
                )
            )
            count += 1
    else:
        session.add(
            DirtyWorkQueue(
                entity_id=None,
                entity_type=entity_type,
                reason=reason,
                created_at=now,
                processed_at=None,
            )
        )
        count = 1

    if commit:
        await session.commit()
    return count
