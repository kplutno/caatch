"""Fast set-based SQL duplicate Person merge & dismiss operations.

All CPU/embedding-intensive duplicate candidate discovery runs strictly out-of-band
in the `caatch-graph-maintenance` Kubernetes CronJob (`pipelines/caatch_pipelines/duplicate_candidates.py`).
This module executes purely set-based indexed SQL statements (zero full-edge ORM
hydration or N+1 row loops) so merging even high-degree entities completes in milliseconds.
"""

import time
import uuid
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import and_, delete, func, update
from sqlalchemy import select as sa_select
from sqlalchemy.orm import aliased
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.connection import Connection
from app.models.duplicate_candidate import PersonDuplicateCandidate
from app.models.entity import Entity, EntityType
from app.models.resilience import EntityAlias
from app.models.source import SourceReference
from app.services.db_resilience import run_with_db_retry
from app.services.dirty_queue import enqueue_dirty_work

_PLACEHOLDER_PREFIXES: tuple[str, ...] = (
    "public figure mentioned in ",
    "mentioned in news",
    "auto-extracted",
)


def _is_meaningful_bio(desc: str | None) -> bool:
    if not desc:
        return False
    s = desc.strip()
    if len(s) < 20:
        return False
    low = s.lower()
    return not any(low.startswith(p) for p in _PLACEHOLDER_PREFIXES)


def _is_wikidata_qid(ext_id: str | None) -> bool:
    return bool(
        ext_id and len(ext_id) >= 2 and ext_id[0] == "Q" and ext_id[1:].isdigit()
    )


async def merge_duplicate_people(
    session: AsyncSession,
    *,
    keep_id: uuid.UUID,
    remove_id: uuid.UUID,
    candidate_id: uuid.UUID | None = None,
    reviewer_email: str | None = None,
) -> dict[str, Any]:
    """Atomically merge `remove_id` into `keep_id` using set-based indexed SQL."""
    if keep_id == remove_id:
        raise ValueError("keep_id and remove_id must be distinct people")

    return await run_with_db_retry(
        session,
        lambda: _merge_duplicate_people_once(
            session,
            keep_id=keep_id,
            remove_id=remove_id,
            candidate_id=candidate_id,
            reviewer_email=reviewer_email,
        ),
        max_attempts=4,
        base_delay_seconds=0.1,
    )


async def _merge_duplicate_people_once(
    session: AsyncSession,
    *,
    keep_id: uuid.UUID,
    remove_id: uuid.UUID,
    candidate_id: uuid.UUID | None = None,
    reviewer_email: str | None = None,
) -> dict[str, Any]:
    t0 = time.perf_counter()
    keep = await session.get(Entity, keep_id)
    remove = await session.get(Entity, remove_id)
    if keep is None or keep.type != EntityType.person:
        raise LookupError("Surviving person not found")
    if remove is None or remove.type != EntityType.person:
        raise LookupError("Duplicate person not found")

    keep_name = keep.name
    remove_name = remove.name
    now = datetime.now(UTC).replace(tzinfo=None)

    # 1. Enrich surviving person metadata in-place (0 extra queries)
    keep_has_bio = _is_meaningful_bio(keep.description)
    rem_has_bio = _is_meaningful_bio(remove.description)
    if (not keep_has_bio and rem_has_bio) or (
        rem_has_bio
        and len((remove.description or "").strip())
        > len((keep.description or "").strip()) + 30
    ):
        keep.description = remove.description
    if not keep.country_code and remove.country_code:
        keep.country_code = remove.country_code
        keep.country_name = remove.country_name
    if not keep.region and remove.region:
        keep.region = remove.region
    if not keep.city and remove.city:
        keep.city = remove.city
    if keep.occurred_at is None and remove.occurred_at is not None:
        keep.occurred_at = remove.occurred_at
    if keep.ended_at is None and remove.ended_at is not None:
        keep.ended_at = remove.ended_at
    if (
        (not _is_wikidata_qid(keep.external_id))
        and _is_wikidata_qid(remove.external_id)
        or not keep.external_id
        and remove.external_id
    ):
        keep.external_id = remove.external_id
    if remove.is_fictional and not keep.is_fictional:
        keep.is_fictional = True
    keep.relevance_score = max(keep.relevance_score, remove.relevance_score)
    session.add(keep)

    # 2. Set-based SQL connection dedup & relink (ZERO ORM row loading!)
    k_conn = aliased(Connection)

    # 2a. Remove edges between remove_id and keep_id that would become self-loops
    res_self_out = await session.exec(
        delete(Connection).where(
            and_(
                col(Connection.source_id) == remove_id,
                col(Connection.target_id) == keep_id,
            )
        )
    )
    res_self_in = await session.exec(
        delete(Connection).where(
            and_(
                col(Connection.source_id) == keep_id,
                col(Connection.target_id) == remove_id,
            )
        )
    )

    # 2b. Remove outgoing connections on remove_id already present on keep_id
    res_dup_out = await session.exec(
        delete(Connection).where(
            and_(
                col(Connection.source_id) == remove_id,
                sa_select(col(k_conn.id))
                .where(
                    and_(
                        col(k_conn.source_id) == keep_id,
                        col(k_conn.target_id) == col(Connection.target_id),
                        col(k_conn.label) == col(Connection.label),
                    )
                )
                .exists(),
            )
        )
    )

    # 2c. Remove incoming connections on remove_id already present on keep_id
    res_dup_in = await session.exec(
        delete(Connection).where(
            and_(
                col(Connection.target_id) == remove_id,
                sa_select(col(k_conn.id))
                .where(
                    and_(
                        col(k_conn.target_id) == keep_id,
                        col(k_conn.source_id) == col(Connection.source_id),
                        col(k_conn.label) == col(Connection.label),
                    )
                )
                .exists(),
            )
        )
    )

    # 2d. Bulk-relink remaining unique outgoing & incoming edges in 2 indexed UPDATEs
    res_relink_out = await session.exec(
        update(Connection)
        .where(col(Connection.source_id) == remove_id)
        .values(source_id=keep_id, weight_updated_at=None)
    )
    res_relink_in = await session.exec(
        update(Connection)
        .where(col(Connection.target_id) == remove_id)
        .values(target_id=keep_id, weight_updated_at=None)
    )

    connections_deduped = (
        int(res_self_out.rowcount or 0)
        + int(res_self_in.rowcount or 0)
        + int(res_dup_out.rowcount or 0)
        + int(res_dup_in.rowcount or 0)
    )
    connections_relinked = int(res_relink_out.rowcount or 0) + int(
        res_relink_in.rowcount or 0
    )

    # 3. Set-based SQL provenance dedup & relink (2 indexed SQL statements!)
    k_src = aliased(SourceReference)
    res_src_dup = await session.exec(
        delete(SourceReference).where(
            and_(
                col(SourceReference.target_id) == remove_id,
                sa_select(col(k_src.id))
                .where(
                    and_(
                        col(k_src.target_id) == keep_id,
                        col(k_src.source_name) == col(SourceReference.source_name),
                        col(k_src.url) == col(SourceReference.url),
                    )
                )
                .exists(),
            )
        )
    )
    res_src_relink = await session.exec(
        update(SourceReference)
        .where(col(SourceReference.target_id) == remove_id)
        .values(target_id=keep_id)
    )
    sources_deduped = int(res_src_dup.rowcount or 0)
    sources_relinked = int(res_src_relink.rowcount or 0)

    # 4. Bulk-redirect transitive aliases + upsert remove_id -> keep_id alias
    await session.exec(
        update(EntityAlias)
        .where(col(EntityAlias.canonical_id) == remove_id)
        .values(canonical_id=keep_id)
    )
    existing_alias = await session.get(EntityAlias, remove_id)
    if existing_alias is not None:
        existing_alias.canonical_id = keep_id
        existing_alias.reason = "human_review_merge"
        existing_alias.merged_at = now
        session.add(existing_alias)
    else:
        session.add(
            EntityAlias(
                alias_id=remove_id,
                canonical_id=keep_id,
                entity_type=EntityType.person.value,
                reason="human_review_merge",
                merged_at=now,
            )
        )

    # 5. Clean up duplicate candidate rows touching remove_id via 2 indexed DELETEs
    if candidate_id is not None:
        await session.exec(
            update(PersonDuplicateCandidate)
            .where(col(PersonDuplicateCandidate.id) == candidate_id)
            .values(
                status="merged",
                merged_into_id=keep_id,
                reviewed_by_email=reviewer_email,
                reviewed_at=now,
            )
        )
    await session.exec(
        delete(PersonDuplicateCandidate).where(
            col(PersonDuplicateCandidate.person_a_id) == remove_id
        )
    )
    await session.exec(
        delete(PersonDuplicateCandidate).where(
            col(PersonDuplicateCandidate.person_b_id) == remove_id
        )
    )

    # 6. Recompute surviving connection_count using 2 fast indexed COUNT(*) queries
    out_cnt = int(
        (
            await session.exec(
                select(func.count())
                .select_from(Connection)
                .where(col(Connection.source_id) == keep_id)
            )
        ).one()
    )
    in_cnt = int(
        (
            await session.exec(
                select(func.count())
                .select_from(Connection)
                .where(col(Connection.target_id) == keep_id)
            )
        ).one()
    )
    keep.connection_count = out_cnt + in_cnt
    session.add(keep)

    await session.flush()

    # Single-row DELETE avoids CockroachDB multi-row GIN inverted-index lock contention
    await session.exec(delete(Entity).where(col(Entity.id) == remove_id))
    await session.commit()

    await enqueue_dirty_work(
        session,
        reason="person_merged",
        entity_ids=[keep_id],
        entity_type=EntityType.person.value,
    )

    return {
        "status": "merged",
        "keep_id": str(keep_id),
        "keep_name": keep_name,
        "removed_id": str(remove_id),
        "removed_name": remove_name,
        "connections_relinked": connections_relinked,
        "connections_deduped": connections_deduped,
        "sources_relinked": sources_relinked,
        "sources_deduped": sources_deduped,
        "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
    }


async def dismiss_duplicate_candidate(
    session: AsyncSession,
    *,
    candidate_id: uuid.UUID,
    reviewer_email: str | None = None,
) -> dict[str, Any]:
    """Permanently mark a duplicate person candidate as not-a-duplicate."""
    cand = await session.get(PersonDuplicateCandidate, candidate_id)
    if cand is None:
        raise LookupError("Duplicate candidate not found")
    cand.status = "dismissed"
    cand.reviewed_by_email = reviewer_email
    cand.reviewed_at = datetime.now(UTC).replace(tzinfo=None)
    session.add(cand)
    await session.commit()
    return {
        "status": "dismissed",
        "id": str(cand.id),
    }
