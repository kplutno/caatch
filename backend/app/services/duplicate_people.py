"""Pure-DB human-in-the-loop duplicate Person merge & dismiss operations.

All CPU/embedding-intensive duplicate candidate discovery runs strictly out-of-band
in the `caatch-find-duplicate-people` Kubernetes CronJob (`ingestion/caatch_ingestion/duplicate_candidates.py`).
This module performs ONLY lightweight indexed database reads & writes when a moderator
or admin approves a merge or dismisses a candidate pair in `/admin`.
"""

import uuid
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import delete, func
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.connection import Connection
from app.models.duplicate_candidate import PersonDuplicateCandidate
from app.models.entity import Entity, EntityType
from app.models.resilience import EntityAlias
from app.models.source import SourceReference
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
    """Atomically merge `remove_id` into `keep_id` after human review.

    - Enriches missing metadata on `keep` from `remove` (preferring richer bio/QID).
    - Relinks all connections & sources without duplicates or self-loops (using indexed
      single-column queries on `source_id` and `target_id` — zero OR table scans).
    - Records a permanent `EntityAlias(reason='human_review_merge')` redirect.
    - Updates candidate status to `'merged'` and cleans up other pending pairs touching `remove_id`.
    - Deletes `remove_id` as a single-row DELETE and queues `keep_id` for batch projection refresh.
    """
    if keep_id == remove_id:
        raise ValueError("keep_id and remove_id must be distinct people")

    keep = await session.get(Entity, keep_id)
    remove = await session.get(Entity, remove_id)
    if keep is None or keep.type != EntityType.person:
        raise LookupError("Surviving person not found")
    if remove is None or remove.type != EntityType.person:
        raise LookupError("Duplicate person not found")

    now = datetime.now(UTC).replace(tzinfo=None)

    # 1. Enrich surviving person with any richer/missing metadata from duplicate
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
    session.add(keep)

    # 2. Relink connections using separate indexed queries on source_id & target_id
    keep_out = list(
        (
            await session.exec(
                select(Connection).where(col(Connection.source_id) == keep_id)
            )
        ).all()
    )
    keep_in = list(
        (
            await session.exec(
                select(Connection).where(col(Connection.target_id) == keep_id)
            )
        ).all()
    )
    seen_edges: set[tuple[uuid.UUID, uuid.UUID, str]] = {
        (c.source_id, c.target_id, str(getattr(c.label, "value", c.label)))
        for c in (*keep_out, *keep_in)
    }

    rem_out = list(
        (
            await session.exec(
                select(Connection).where(col(Connection.source_id) == remove_id)
            )
        ).all()
    )
    rem_in = list(
        (
            await session.exec(
                select(Connection).where(col(Connection.target_id) == remove_id)
            )
        ).all()
    )
    rem_conns_by_id = {c.id: c for c in (*rem_out, *rem_in)}

    connections_relinked = 0
    connections_deduped = 0
    for conn in rem_conns_by_id.values():
        new_src = keep_id if conn.source_id == remove_id else conn.source_id
        new_dst = keep_id if conn.target_id == remove_id else conn.target_id
        lbl = str(getattr(conn.label, "value", conn.label))
        edge_key = (new_src, new_dst, lbl)
        if new_src == new_dst or edge_key in seen_edges:
            await session.delete(conn)
            connections_deduped += 1
        else:
            seen_edges.add(edge_key)
            conn.source_id = new_src
            conn.target_id = new_dst
            conn.weight_updated_at = None
            session.add(conn)
            connections_relinked += 1

    # 3. Relink provenance SourceReference rows without duplicating (source_name, url)
    keep_sources = (
        await session.exec(
            select(SourceReference).where(col(SourceReference.target_id) == keep_id)
        )
    ).all()
    seen_urls: set[tuple[str, str]] = {(s.source_name, s.url) for s in keep_sources}

    rem_sources = (
        await session.exec(
            select(SourceReference).where(col(SourceReference.target_id) == remove_id)
        )
    ).all()
    sources_relinked = 0
    sources_deduped = 0
    for src in rem_sources:
        skey = (src.source_name, src.url)
        if skey in seen_urls:
            await session.delete(src)
            sources_deduped += 1
        else:
            seen_urls.add(skey)
            src.target_id = keep_id
            session.add(src)
            sources_relinked += 1

    # 4. Record permanent EntityAlias redirect (including transitive aliases)
    prior_aliases = (
        await session.exec(
            select(EntityAlias).where(col(EntityAlias.canonical_id) == remove_id)
        )
    ).all()
    for prior in prior_aliases:
        prior.canonical_id = keep_id
        session.add(prior)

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

    # 5. Update candidate review records before deleting `remove_id`
    if candidate_id is not None:
        cand = await session.get(PersonDuplicateCandidate, candidate_id)
        if cand is not None:
            cand.status = "merged"
            cand.merged_into_id = keep_id
            cand.reviewed_by_email = reviewer_email
            cand.reviewed_at = now
            session.add(cand)

    other_as_a = list(
        (
            await session.exec(
                select(PersonDuplicateCandidate).where(
                    col(PersonDuplicateCandidate.person_a_id) == remove_id
                )
            )
        ).all()
    )
    other_as_b = list(
        (
            await session.exec(
                select(PersonDuplicateCandidate).where(
                    col(PersonDuplicateCandidate.person_b_id) == remove_id
                )
            )
        ).all()
    )
    for row in (*other_as_a, *other_as_b):
        await session.delete(row)

    keep.connection_count = len(seen_edges)
    keep.relevance_score = max(keep.relevance_score, remove.relevance_score)
    session.add(keep)

    await session.flush()

    # Single-row DELETE avoids CockroachDB multi-row inverted-index lock-table contention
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
        "keep_name": keep.name,
        "removed_id": str(remove_id),
        "removed_name": remove.name,
        "connections_relinked": connections_relinked,
        "connections_deduped": connections_deduped,
        "sources_relinked": sources_relinked,
        "sources_deduped": sources_deduped,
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


async def count_pending_duplicate_candidates(session: AsyncSession) -> int:
    return int(
        (
            await session.exec(
                select(func.count())
                .select_from(PersonDuplicateCandidate)
                .where(col(PersonDuplicateCandidate.status) == "pending")
            )
        ).one()
    )
