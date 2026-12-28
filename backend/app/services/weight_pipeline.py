"""Batched streaming Link Weight Calculation Pipeline.

Walks `connection` in bounded keyset batches (`ORDER BY id LIMIT :batch_size`) so
memory stays O(batch_size) even at hundreds of thousands of links:
1. Resolves source & target entities + provenance source counts for each batch.
2. Evaluates per-`(source_type, label, target_type)` freshness decay & provenance
   boost and persists `connection.freshness`, `connection.weight`, and
   `connection.weight_updated_at` via single-round-trip `UNNEST` bulk UPDATEs.
3. Aggregates `entity.connection_count` and `entity.relevance_score` directly from
   persisted link weights in SQL for all affected (or all) entities.
"""

import time
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import func, or_, text, union_all
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.connection import Connection, ConnectionLabel
from app.models.entity import Entity
from app.models.media import MediaOutlet
from app.models.source import SourceReference
from app.services.freshness import evaluate_connection_freshness
from app.services.media_registry import (
    build_outlet_lookup,
    resolve_outlet,
    spectrum_bucket,
)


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
    conns_by_id: dict[uuid.UUID, Connection],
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
            conn_obj = conns_by_id.get(cid)
            if conn_obj is not None:
                conn_obj.freshness = fresh
                conn_obj.weight = w
                conn_obj.weight_updated_at = ts
                conn_obj.source_type = stype
                conn_obj.target_type = dtype
                conn_obj.effective_at = eff_at
                session.add(conn_obj)


async def _aggregate_entity_scores_from_links(
    session: AsyncSession,
    entity_ids: Sequence[uuid.UUID] | None = None,
    *,
    batch_size: int = 5000,
    commit_per_chunk: bool = False,
) -> int:
    """Recompute entity `connection_count` and `relevance_score` from persisted link weights."""
    out_edges: Any = select(
        col(Connection.source_id).label("eid"),
        col(Connection.weight).label("w"),
    )
    in_edges: Any = select(
        col(Connection.target_id).label("eid"),
        col(Connection.weight).label("w"),
    )
    if entity_ids is not None:
        id_list = list(dict.fromkeys(entity_ids))
        if not id_list:
            return 0
        out_edges = out_edges.where(col(Connection.source_id).in_(id_list))
        in_edges = in_edges.where(col(Connection.target_id).in_(id_list))

    all_edges = union_all(out_edges, in_edges).subquery()
    agg_stmt = select(
        all_edges.c.eid,
        func.count().label("cc"),
        func.coalesce(func.sum(all_edges.c.w), 0.0).label("rs"),
    ).group_by(all_edges.c.eid)

    agg_rows = (await session.exec(agg_stmt)).all()
    score_map: dict[uuid.UUID, tuple[int, float]] = {
        row[0]: (int(row[1]), round(float(row[2]), 4)) for row in agg_rows
    }

    if entity_ids is not None:
        target_ids = list(dict.fromkeys(entity_ids))
    else:
        target_ids = list((await session.exec(select(col(Entity.id)))).all())

    if not target_ids:
        return 0

    dialect_name = session.get_bind().dialect.name
    if dialect_name in {"cockroachdb", "postgresql"} and len(target_ids) > 20:
        for offset in range(0, len(target_ids), batch_size):
            chunk_ids = target_ids[offset : offset + batch_size]
            ccs = [score_map.get(eid, (0, 0.0))[0] for eid in chunk_ids]
            scores = [score_map.get(eid, (0, 0.0))[1] for eid in chunk_ids]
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
                    "ids": [str(eid) for eid in chunk_ids],
                    "ccs": ccs,
                    "scores": scores,
                },
            )
            if commit_per_chunk:
                await session.commit()
    else:
        for offset in range(0, len(target_ids), batch_size):
            chunk_ids = target_ids[offset : offset + batch_size]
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
    batch_size: int = 5000,
    now: datetime | None = None,
    commit: bool = True,
) -> WeightPipelineStats:
    """Calculate and persist link weights in bounded keyset batches, then roll up entity scores.

    - When `stale_after_hours` is set, processes only links whose `weight_updated_at`
      is NULL or older than `now - stale_after_hours` (incremental TTL refresh).
    - When `entity_ids` is set, refreshes only links touching those entities (fast path
      for single-connection API writes).
    - Otherwise streams through all links in `batch_size` keyset chunks.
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

    last_id: uuid.UUID | None = None
    links_processed = 0
    links_updated = 0
    batches = 0
    touched_entities: set[uuid.UUID] = set(entity_ids or ())

    # Load media outlet ratings once in memory (O(100) rows) for reliability + cross-spectrum scoring
    media_outlets = list((await session.exec(select(MediaOutlet))).all())
    outlets_by_domain, outlets_by_alias = build_outlet_lookup(media_outlets)

    while True:
        stmt = select(Connection)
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

        stmt = stmt.order_by(col(Connection.id).asc()).limit(batch_size)
        chunk = list((await session.exec(stmt)).all())
        if not chunk:
            break

        batches += 1
        last_id = chunk[-1].id
        links_processed += len(chunk)

        # Hydrate all endpoints for this chunk in one indexed IN query
        endpoint_ids = list({c.source_id for c in chunk} | {c.target_id for c in chunk})
        ents = (
            await session.exec(select(Entity).where(col(Entity.id).in_(endpoint_ids)))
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
        for tid, url, sname in src_rows:
            src_counts[tid] = src_counts.get(tid, 0) + 1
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

        # Also gather Publication -[MENTIONS]-> target_event ratings so event links
        # inherit source reliability & cross-spectrum corroboration from citing articles!
        event_ids = [
            e.id for e in ents if str(getattr(e.type, "value", e.type)) == "event"
        ]
        event_rel_sums: dict[uuid.UUID, list[float]] = {}
        event_buckets: dict[uuid.UUID, set[str]] = {}
        if event_ids:
            pub_rows = (
                await session.exec(
                    select(
                        col(Connection.target_id),
                        col(Entity.media_reliability),
                        col(Entity.media_leaning),
                    )
                    .join(Entity, col(Entity.id) == col(Connection.source_id))
                    .where(
                        (col(Connection.label) == ConnectionLabel.MENTIONS.value)
                        & (col(Connection.target_id).in_(event_ids))
                        & (col(Entity.media_reliability).is_not(None))
                    )
                )
            ).all()
            for ev_id, pub_rel, pub_lean in pub_rows:
                if pub_rel is not None:
                    event_rel_sums.setdefault(ev_id, []).append(float(pub_rel))
                bkt = spectrum_bucket(str(pub_lean) if pub_lean else None)
                if bkt:
                    event_buckets.setdefault(ev_id, set()).add(bkt)

        updates: list[
            tuple[uuid.UUID, float, float, datetime, str, str, datetime | None]
        ] = []
        conns_by_id: dict[uuid.UUID, Connection] = {}
        for conn in chunk:
            src_ent = entity_map.get(conn.source_id)
            dst_ent = entity_map.get(conn.target_id)
            if src_ent is None or dst_ent is None:
                continue
            rels = list(src_rel_sums.get(conn.id, ()))
            buckets = set(src_buckets.get(conn.id, ()))
            if conn.target_id in event_rel_sums:
                rels.extend(event_rel_sums[conn.target_id])
                buckets.update(event_buckets.get(conn.target_id, ()))
            elif conn.source_id in event_rel_sums:
                rels.extend(event_rel_sums[conn.source_id])
                buckets.update(event_buckets.get(conn.source_id, ()))
            avg_rel = (sum(rels) / len(rels)) if rels else None
            score = evaluate_connection_freshness(
                src_ent,
                conn,
                dst_ent,
                now=ref_now,
                source_count=src_counts.get(conn.id, 0) + len(rels),
                avg_reliability=avg_rel,
                spectrum_buckets=len(buckets),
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
            conns_by_id[conn.id] = conn
            touched_entities.add(conn.source_id)
            touched_entities.add(conn.target_id)

        await _flush_connection_weights(session, updates, conns_by_id)
        links_updated += len(updates)

        # Commit every 2 batches on CockroachDB/PostgreSQL to avoid mega write-intent txns
        if commit and batches % 2 == 0:
            await session.commit()

        if len(chunk) < batch_size:
            break

    # Roll up entity connection_count & relevance_score from persisted link weights
    if mode == "full" and label is None:
        entities_updated = await _aggregate_entity_scores_from_links(
            session, None, batch_size=batch_size, commit_per_chunk=commit
        )
    elif touched_entities:
        entities_updated = await _aggregate_entity_scores_from_links(
            session,
            list(touched_entities),
            batch_size=batch_size,
            commit_per_chunk=commit,
        )
    else:
        entities_updated = 0

    if commit:
        await session.commit()

    duration_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    return WeightPipelineStats(
        mode=mode,
        links_processed=links_processed,
        links_updated=links_updated,
        entities_updated=entities_updated,
        batches=batches,
        duration_ms=duration_ms,
    )
