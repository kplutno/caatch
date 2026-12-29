"""Batched streaming Link Weight Calculation Pipeline.

Walks `connection` in small, low-contention keyset batches so memory and
CockroachDB write-intent hold times stay tiny even at hundreds of thousands of links:
1. Uses index-backed spans on `ix_connection_weight_updated_at` for incremental runs
   (avoiding 100k+ row scans caused by `OR` + `ORDER BY id`).
2. Evaluates per-`(source_type, label, target_type)` freshness decay & provenance
   boost and persists `connection.freshness`, `connection.weight`, `source_type`,
   `target_type`, `effective_at`, and `weight_updated_at` via single-round-trip
   `UNNEST` bulk UPDATEs committed per small batch with retry.
3. Aggregates `entity.connection_count` and `entity.relevance_score` directly from
   persisted link weights in SQL for all affected (or all) entities.
"""

import asyncio
import logging
import time
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import and_, case, func, or_, text, tuple_, union_all
from sqlalchemy import select as sa_select
from sqlalchemy import update as sa_update
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from caatch_pipelines.db_models import (
    Connection,
    ConnectionLabel,
    Entity,
    MediaOutlet,
    SourceReference,
    run_with_db_retry,
)
from caatch_pipelines.jobs.freshness import (
    compute_entity_relevance_score,
    evaluate_connection_freshness,
)
from caatch_pipelines.jobs.media_registry import (
    build_outlet_lookup,
    extract_domain,
    resolve_outlet,
    spectrum_bucket,
)

_logger = logging.getLogger("caatch_pipelines.weight_pipeline")


@dataclass(frozen=True)
class WeightPipelineStats:
    """Telemetry returned by a link weight calculation pipeline run."""

    mode: str
    links_processed: int
    links_updated: int
    entities_updated: int
    batches: int
    duration_ms: float


async def _flush_connection_weights(
    session: AsyncSession,
    updates: list[tuple[uuid.UUID, float, float, datetime, str, str, datetime | None]],
) -> None:
    if not updates:
        return
    dialect_name = session.get_bind().dialect.name
    if dialect_name in {"cockroachdb", "postgresql"}:
        await session.execute(
            text(
                """
                UPDATE connection AS c
                SET
                    freshness = u.freshness,
                    weight = u.weight,
                    weight_updated_at = u.updated_at,
                    source_type = u.source_type,
                    target_type = u.target_type,
                    effective_at = u.effective_at
                FROM unnest(
                    CAST(:ids AS uuid[]),
                    CAST(:freshnesses AS float8[]),
                    CAST(:weights AS float8[]),
                    CAST(:updated_ats AS timestamp[]),
                    CAST(:source_types AS text[]),
                    CAST(:target_types AS text[]),
                    CAST(:effective_ats AS timestamp[])
                ) AS u(id, freshness, weight, updated_at, source_type, target_type, effective_at)
                WHERE c.id = u.id
                """
            ),
            {
                "ids": [str(r[0]) for r in updates],
                "freshnesses": [r[1] for r in updates],
                "weights": [r[2] for r in updates],
                "updated_ats": [r[3] for r in updates],
                "source_types": [r[4] for r in updates],
                "target_types": [r[5] for r in updates],
                "effective_ats": [r[6] for r in updates],
            },
        )
    else:
        for cid, fresh, w, ts, stype, dtype, eff_at in updates:
            await session.execute(
                sa_update(Connection)
                .where(col(Connection.id) == cid)
                .values(
                    freshness=fresh,
                    weight=w,
                    weight_updated_at=ts,
                    source_type=stype,
                    target_type=dtype,
                    effective_at=eff_at,
                )
            )


async def _aggregate_entity_scores_from_links(
    session: AsyncSession,
    entity_ids: Sequence[uuid.UUID] | None = None,
    *,
    now: datetime | None = None,
    batch_size: int = 500,
    commit_per_chunk: bool = False,
) -> int:
    """Recompute entity `connection_count` and category-saturated `relevance_score`."""
    ref_now = (now or datetime.now(UTC)).replace(tzinfo=None)
    cutoff_24h = ref_now - timedelta(hours=24)
    cutoff_14d = ref_now - timedelta(days=14)

    def _build_agg_stmt(subset: list[uuid.UUID] | None) -> Any:
        out_edges: Any = select(
            col(Connection.source_id).label("eid"),
            col(Connection.label).label("lbl"),
            col(Connection.weight).label("w"),
            col(Connection.effective_at).label("eff_at"),
        )
        in_edges: Any = select(
            col(Connection.target_id).label("eid"),
            col(Connection.label).label("lbl"),
            col(Connection.weight).label("w"),
            col(Connection.effective_at).label("eff_at"),
        )
        if subset is not None:
            out_edges = out_edges.where(col(Connection.source_id).in_(subset))
            in_edges = in_edges.where(col(Connection.target_id).in_(subset))

        all_edges = union_all(out_edges, in_edges).subquery()
        is_news_lbl = all_edges.c.lbl.in_(
            [ConnectionLabel.ATTENDED.value, ConnectionLabel.MENTIONS.value]
        )
        return sa_select(
            all_edges.c.eid,
            func.count().label("cc"),
            func.coalesce(
                func.sum(
                    case(
                        (
                            all_edges.c.lbl == ConnectionLabel.ATTENDED.value,
                            all_edges.c.w,
                        ),
                        else_=0.0,
                    )
                ),
                0.0,
            ).label("ev_w"),
            func.coalesce(
                func.sum(
                    case(
                        (
                            all_edges.c.lbl == ConnectionLabel.MENTIONS.value,
                            all_edges.c.w,
                        ),
                        else_=0.0,
                    )
                ),
                0.0,
            ).label("men_w"),
            func.coalesce(
                func.sum(
                    case(
                        (
                            all_edges.c.lbl.in_(
                                [
                                    ConnectionLabel.MEMBER_OF.value,
                                    ConnectionLabel.LOCATED_IN.value,
                                ]
                            ),
                            all_edges.c.w,
                        ),
                        else_=0.0,
                    )
                ),
                0.0,
            ).label("struct_w"),
            func.coalesce(
                func.sum(
                    case(
                        (
                            and_(
                                is_news_lbl,
                                all_edges.c.eff_at.is_not(None),
                                all_edges.c.eff_at >= cutoff_24h,
                            ),
                            all_edges.c.w,
                        ),
                        else_=0.0,
                    )
                ),
                0.0,
            ).label("w_24h"),
            func.coalesce(
                func.sum(
                    case(
                        (
                            and_(
                                is_news_lbl,
                                all_edges.c.eff_at.is_not(None),
                                all_edges.c.eff_at >= cutoff_14d,
                            ),
                            all_edges.c.w,
                        ),
                        else_=0.0,
                    )
                ),
                0.0,
            ).label("w_14d"),
        ).group_by(all_edges.c.eid)

    agg_rows: list[Any] = []
    fictional_ids: set[uuid.UUID] = set()
    if entity_ids is not None:
        id_list = list(dict.fromkeys(entity_ids))
        if not id_list:
            return 0
        # Chunk IN-lists cleanly below asyncpg's 32,767 bind-parameter limit
        in_chunk = 2000
        for off in range(0, len(id_list), in_chunk):
            sub_ids = id_list[off : off + in_chunk]
            agg_rows.extend((await session.execute(_build_agg_stmt(sub_ids))).all())
            fic_chunk = (
                await session.exec(
                    select(col(Entity.id)).where(
                        col(Entity.is_fictional).is_(True),
                        col(Entity.id).in_(sub_ids),
                    )
                )
            ).all()
            fictional_ids.update(fic_chunk)
    else:
        agg_rows = list((await session.execute(_build_agg_stmt(None))).all())
        fictional_ids = set(
            (
                await session.exec(
                    select(col(Entity.id)).where(col(Entity.is_fictional).is_(True))
                )
            ).all()
        )

    score_map: dict[uuid.UUID, tuple[int, float]] = {}
    for eid, cc, ev_w, men_w, struct_w, w_24h, w_14d in agg_rows:
        score = compute_entity_relevance_score(
            event_weight_sum=float(ev_w),
            mention_weight_sum=float(men_w),
            structural_weight_sum=float(struct_w),
            weight_24h=float(w_24h),
            weight_14d=float(w_14d),
            is_fictional=eid in fictional_ids,
        )
        score_map[eid] = (int(cc), score)

    if entity_ids is not None:
        target_ids = list(dict.fromkeys(entity_ids))
    else:
        target_ids = list((await session.exec(select(col(Entity.id)))).all())

    if not target_ids:
        return 0

    dialect_name = session.get_bind().dialect.name
    chunk_size = max(100, min(batch_size, 1000))
    if dialect_name in {"cockroachdb", "postgresql"} and len(target_ids) > 20:
        for offset in range(0, len(target_ids), chunk_size):
            chunk_ids = target_ids[offset : offset + chunk_size]
            ccs = [score_map.get(eid, (0, 0.0))[0] for eid in chunk_ids]
            scores = [score_map.get(eid, (0, 0.0))[1] for eid in chunk_ids]

            async def _flush_entity_chunk(
                c_ids: list[uuid.UUID] = chunk_ids,
                c_ccs: list[int] = ccs,
                c_scores: list[float] = scores,
            ) -> None:
                await session.execute(
                    text(
                        """
                        UPDATE entity AS e
                        SET connection_count = u.cc, relevance_score = u.rs
                        FROM unnest(
                            CAST(:ids AS uuid[]),
                            CAST(:ccs AS int4[]),
                            CAST(:scores AS float8[])
                        ) AS u(id, cc, rs)
                        WHERE e.id = u.id
                        """
                    ),
                    {
                        "ids": [str(eid) for eid in c_ids],
                        "ccs": c_ccs,
                        "scores": c_scores,
                    },
                )
                if commit_per_chunk:
                    await session.commit()

            if commit_per_chunk:
                await run_with_db_retry(session, _flush_entity_chunk)
                await asyncio.sleep(0.01)
            else:
                await _flush_entity_chunk()
    else:
        for offset in range(0, len(target_ids), chunk_size):
            chunk_ids = target_ids[offset : offset + chunk_size]
            ents = (
                await session.exec(select(Entity).where(col(Entity.id).in_(chunk_ids)))
            ).all()
            for ent in ents:
                cc, rs = score_map.get(ent.id, (0, 0.0))
                ent.connection_count = cc
                ent.relevance_score = rs
                session.add(ent)

    return len(target_ids)


async def run_link_weight_pipeline(
    session: AsyncSession,
    *,
    stale_after_hours: float | None = None,
    label: ConnectionLabel | None = None,
    entity_ids: Sequence[uuid.UUID] | None = None,
    batch_size: int = 500,
    now: datetime | None = None,
    commit: bool = True,
) -> WeightPipelineStats:
    """Calculate and persist link weights in small keyset batches, then roll up entity scores.

    - When `stale_after_hours` is set, uses two index-backed passes on
      `ix_connection_weight_updated_at` (`IS NULL` then `< cutoff`) to avoid
      full-table scans.
    - Commits every small batch (default 500 rows) with per-batch 40001 retry and a
      brief yield on CockroachDB/PostgreSQL so background refreshes never block
      interactive detail-page reads.
    """
    t0 = time.perf_counter()
    ref_now = (now or datetime.now(UTC)).replace(tzinfo=None)
    cutoff = (
        ref_now - timedelta(hours=stale_after_hours)
        if stale_after_hours is not None
        else None
    )

    mode = (
        "targeted"
        if entity_ids is not None
        else ("incremental" if cutoff is not None else "full")
    )

    dialect_name = session.get_bind().dialect.name
    is_distributed_db = dialect_name in {"cockroachdb", "postgresql"}
    effective_batch_size = (
        max(100, min(batch_size, 1000)) if is_distributed_db else max(100, batch_size)
    )

    links_processed = 0
    links_updated = 0
    batches = 0
    touched_entities: set[uuid.UUID] = set(entity_ids or ())

    # Load media outlet ratings once in memory (O(100) rows) and detach from the ORM session
    # so subsequent per-batch `session.rollback()` retries NEVER expire them (`MissingGreenlet`).
    media_outlets = list((await session.exec(select(MediaOutlet))).all())
    outlets_by_domain, outlets_by_alias = build_outlet_lookup(media_outlets)
    for outlet_row in media_outlets:
        session.expunge(outlet_row)

    _logger.info(
        "Starting link weight pipeline (mode=%s, stale_after_hours=%s, batch_size=%d, outlets=%d)",
        mode,
        stale_after_hours,
        effective_batch_size,
        len(media_outlets),
    )

    # For incremental runs without extra filters, split into two index-backed passes
    # on ix_connection_weight_updated_at (weight_updated_at, id) instead of an OR scan.
    use_indexed_incremental = (
        cutoff is not None and entity_ids is None and label is None
    )
    passes: list[str] = ["null", "stale"] if use_indexed_incremental else ["default"]

    for pass_name in passes:
        last_id: uuid.UUID | None = None
        last_updated_at: datetime | None = None

        while True:
            stmt = select(Connection)
            if pass_name == "null":
                stmt = stmt.where(col(Connection.weight_updated_at).is_(None))
                if last_id is not None:
                    stmt = stmt.where(col(Connection.id) > last_id)
                stmt = stmt.order_by(col(Connection.id).asc()).limit(
                    effective_batch_size
                )
            elif pass_name == "stale" and cutoff is not None:
                stmt = stmt.where(
                    and_(
                        col(Connection.weight_updated_at).is_not(None),
                        col(Connection.weight_updated_at) < cutoff,
                    )
                )
                if last_updated_at is not None and last_id is not None:
                    stmt = stmt.where(
                        tuple_(col(Connection.weight_updated_at), col(Connection.id))
                        > (last_updated_at, last_id)
                    )
                stmt = stmt.order_by(
                    col(Connection.weight_updated_at).asc(),
                    col(Connection.id).asc(),
                ).limit(effective_batch_size)
            else:
                if last_id is not None:
                    stmt = stmt.where(col(Connection.id) > last_id)
                if label is not None:
                    stmt = stmt.where(col(Connection.label) == label.value)
                if cutoff is not None:
                    stmt = stmt.where(
                        or_(
                            col(Connection.weight_updated_at).is_(None),
                            col(Connection.weight_updated_at) < cutoff,
                        )
                    )
                if entity_ids is not None:
                    scoped_ids = list(dict.fromkeys(entity_ids))
                    if not scoped_ids:
                        break
                    stmt = stmt.where(
                        or_(
                            col(Connection.source_id).in_(scoped_ids),
                            col(Connection.target_id).in_(scoped_ids),
                        )
                    )
                stmt = stmt.order_by(col(Connection.id).asc()).limit(
                    effective_batch_size
                )

            chunk = list((await session.exec(stmt)).all())
            if not chunk:
                break

            batches += 1
            last_id = chunk[-1].id
            last_updated_at = chunk[-1].weight_updated_at
            links_processed += len(chunk)

            # Hydrate all endpoints for this chunk in one indexed IN query
            endpoint_ids = list(
                {c.source_id for c in chunk} | {c.target_id for c in chunk}
            )
            ents = (
                await session.exec(
                    select(Entity).where(col(Entity.id).in_(endpoint_ids))
                )
            ).all()
            entity_map = {e.id: e for e in ents}

            # Hydrate connection provenance sources (counts + media reliability + spectrum buckets)
            chunk_conn_ids = [c.id for c in chunk]
            src_rows = (
                await session.exec(
                    select(
                        col(SourceReference.target_id),
                        col(SourceReference.url),
                        col(SourceReference.source_name),
                    ).where(
                        (col(SourceReference.target_type) == "connection")
                        & (col(SourceReference.target_id).in_(chunk_conn_ids))
                    )
                )
            ).all()
            src_counts: dict[uuid.UUID, int] = {}
            src_rel_sums: dict[uuid.UUID, list[float]] = {}
            src_buckets: dict[uuid.UUID, set[str]] = {}
            src_domains: dict[uuid.UUID, set[str]] = {}
            src_countries: dict[uuid.UUID, set[str]] = {}
            for tid, url, sname in src_rows:
                src_counts[tid] = src_counts.get(tid, 0) + 1
                dom = extract_domain(str(url) if url else None)
                if dom:
                    src_domains.setdefault(tid, set()).add(dom)
                if outlets_by_domain:
                    outlet = resolve_outlet(
                        str(url) if url else None,
                        str(sname) if sname else None,
                        outlets_by_domain,
                        outlets_by_alias,
                    )
                    if outlet is not None:
                        src_rel_sums.setdefault(tid, []).append(
                            float(outlet.reliability_score)
                        )
                        if outlet.country_code:
                            src_countries.setdefault(tid, set()).add(
                                outlet.country_code
                            )
                        bkt = spectrum_bucket(
                            str(
                                getattr(
                                    outlet.political_leaning,
                                    "value",
                                    outlet.political_leaning,
                                )
                            )
                        )
                        if bkt:
                            src_buckets.setdefault(tid, set()).add(bkt)

            # Gather Publication -[MENTIONS]-> target_event ratings & outlet diversity so
            # event links inherit source reliability, cross-spectrum & multi-country reach
            event_ids = [
                e.id for e in ents if str(getattr(e.type, "value", e.type)) == "event"
            ]
            event_rel_sums: dict[uuid.UUID, list[float]] = {}
            event_buckets: dict[uuid.UUID, set[str]] = {}
            event_domains: dict[uuid.UUID, set[str]] = {}
            event_countries: dict[uuid.UUID, set[str]] = {}
            if event_ids:
                pub_rows = (
                    await session.execute(
                        sa_select(
                            col(Connection.target_id),
                            col(Entity.media_reliability),
                            col(Entity.media_leaning),
                            col(Entity.url),
                            col(Entity.country_code),
                        )
                        .join(Entity, col(Entity.id) == col(Connection.source_id))
                        .where(
                            (col(Connection.label) == ConnectionLabel.MENTIONS.value)
                            & (col(Connection.target_id).in_(event_ids))
                        )
                    )
                ).all()
                for ev_id, pub_rel, pub_lean, pub_url, pub_cc in pub_rows:
                    if pub_rel is not None:
                        event_rel_sums.setdefault(ev_id, []).append(float(pub_rel))
                    bkt = spectrum_bucket(str(pub_lean) if pub_lean else None)
                    if bkt:
                        event_buckets.setdefault(ev_id, set()).add(bkt)
                    dom = extract_domain(str(pub_url) if pub_url else None)
                    if dom:
                        event_domains.setdefault(ev_id, set()).add(dom)
                    if pub_cc:
                        event_countries.setdefault(ev_id, set()).add(str(pub_cc))

            updates: list[
                tuple[uuid.UUID, float, float, datetime, str, str, datetime | None]
            ] = []
            for conn in chunk:
                src_ent = entity_map.get(conn.source_id)
                dst_ent = entity_map.get(conn.target_id)
                if src_ent is None or dst_ent is None:
                    continue
                rels = list(src_rel_sums.get(conn.id, ()))
                buckets = set(src_buckets.get(conn.id, ()))
                domains = set(src_domains.get(conn.id, ()))
                countries = set(src_countries.get(conn.id, ()))
                if conn.target_id in event_domains or conn.target_id in event_rel_sums:
                    rels.extend(event_rel_sums.get(conn.target_id, ()))
                    buckets.update(event_buckets.get(conn.target_id, ()))
                    domains.update(event_domains.get(conn.target_id, ()))
                    countries.update(event_countries.get(conn.target_id, ()))
                elif (
                    conn.source_id in event_domains or conn.source_id in event_rel_sums
                ):
                    rels.extend(event_rel_sums.get(conn.source_id, ()))
                    buckets.update(event_buckets.get(conn.source_id, ()))
                    domains.update(event_domains.get(conn.source_id, ()))
                    countries.update(event_countries.get(conn.source_id, ()))
                avg_rel = (sum(rels) / len(rels)) if rels else None
                raw_src_count = src_counts.get(conn.id, 0) + len(rels)
                score = evaluate_connection_freshness(
                    src_ent,
                    conn,
                    dst_ent,
                    now=ref_now,
                    source_count=raw_src_count,
                    avg_reliability=avg_rel,
                    spectrum_buckets=len(buckets),
                    distinct_outlets=len(domains) if domains else raw_src_count,
                    distinct_countries=len(countries),
                )
                eff_at = score.effective_at or (
                    conn.end_time
                    or conn.start_time
                    or dst_ent.ended_at
                    or dst_ent.published_at
                    or dst_ent.occurred_at
                    or src_ent.ended_at
                    or src_ent.published_at
                    or src_ent.occurred_at
                )
                updates.append(
                    (
                        conn.id,
                        score.freshness,
                        score.weight,
                        ref_now,
                        str(getattr(src_ent.type, "value", src_ent.type)),
                        str(getattr(dst_ent.type, "value", dst_ent.type)),
                        eff_at.replace(tzinfo=None) if eff_at is not None else None,
                    )
                )
                touched_entities.add(conn.source_id)
                touched_entities.add(conn.target_id)

            async def _flush_and_commit_batch(
                batch_updates: list[
                    tuple[uuid.UUID, float, float, datetime, str, str, datetime | None]
                ] = updates,
            ) -> None:
                await _flush_connection_weights(session, batch_updates)
                if commit:
                    await session.commit()

            if commit and is_distributed_db:
                await run_with_db_retry(session, _flush_and_commit_batch)
                # Brief yield between small commits so interactive reads never starve
                await asyncio.sleep(0.02)
            else:
                await _flush_and_commit_batch()
            links_updated += len(updates)
            if batches % 10 == 0:
                _logger.info(
                    "Weight pipeline progress: pass=%s batches=%d links_processed=%d links_updated=%d",
                    pass_name,
                    batches,
                    links_processed,
                    links_updated,
                )

            if len(chunk) < effective_batch_size:
                break

    # Roll up entity connection_count & relevance_score from persisted link weights
    _logger.info(
        "Rolling up entity scores from link weights (mode=%s, touched_entities=%d)",
        mode,
        len(touched_entities),
    )
    if mode == "full" and label is None:
        entities_updated = await _aggregate_entity_scores_from_links(
            session,
            None,
            now=ref_now,
            batch_size=effective_batch_size,
            commit_per_chunk=commit,
        )
    elif touched_entities:
        entities_updated = await _aggregate_entity_scores_from_links(
            session,
            list(touched_entities),
            now=ref_now,
            batch_size=effective_batch_size,
            commit_per_chunk=commit,
        )
    else:
        entities_updated = 0

    if commit:
        await session.commit()

    duration_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    _logger.info(
        "Completed link weight pipeline (mode=%s, links_updated=%d, entities_updated=%d, batches=%d, duration_ms=%.1f)",
        mode,
        links_updated,
        entities_updated,
        batches,
        duration_ms,
    )
    return WeightPipelineStats(
        mode=mode,
        links_processed=links_processed,
        links_updated=links_updated,
        entities_updated=entities_updated,
        batches=batches,
        duration_ms=duration_ms,
    )
